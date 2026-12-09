#!/usr/bin/env python3
"""Copy-on-write population of new sparse worktree seats."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_seat_cow as cow
import goalflight_seat_dedupe as dedupe
import goalflight_worktree_pool as pool
from test_worktree_seat_pool import finish_seat_holder

PATTERN_TEXT = "/*\n!/docs-private/build/remote-pytest/\n"
EXCLUDED = Path("docs-private") / "build" / "remote-pytest" / "evidence.txt"


def git(repo: Path, *args: str, input_text: str | None = None) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        input=input_text,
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


def pin_host_git(root: Path) -> None:
    """Point Git config and attribute lookup at empty files under ``root``.

    Fixture creation runs before ``isolated()``, so both call this. A later
    test may point ``XDG_CONFIG_HOME`` at a directory it filled in.
    """
    xdg = root / "xdg"
    xdg.mkdir(parents=True, exist_ok=True)
    global_config = root / "gitconfig.global"
    system_config = root / "gitconfig.system"
    global_config.touch(exist_ok=True)
    system_config.touch(exist_ok=True)
    os.environ["GIT_CONFIG_GLOBAL"] = str(global_config)
    os.environ["GIT_CONFIG_SYSTEM"] = str(system_config)
    os.environ["GIT_ATTR_NOSYSTEM"] = "1"
    os.environ["XDG_CONFIG_HOME"] = str(xdg)


def init_repo(path: Path) -> None:
    git(path, "init", "-b", "main")
    git(path, "config", "user.email", "goalflight-test@example.invalid")
    git(path, "config", "user.name", "Goal Flight Test")
    git(path, "config", "extensions.worktreeConfig", "true")
    git(path, "config", "core.filemode", "true")
    git(path, "config", "core.symlinks", "true")


def make_sparse_repo(root: Path) -> tuple[Path, str, Path]:
    pin_host_git(root)
    repo = root / "repo"
    repo.mkdir()
    init_repo(repo)
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    (repo / "included.txt").write_text("keep me\n", encoding="utf-8")
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    excluded.mkdir(parents=True)
    (excluded / "evidence.txt").write_text("heavy\n", encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "sparse fixture")
    pattern = root / "seat-sparse.pattern"
    pattern.write_text(PATTERN_TEXT, encoding="utf-8")
    return repo.resolve(), git(repo, "rev-parse", "HEAD"), pattern


def make_transition_repo(root: Path) -> tuple[Path, str, str, Path]:
    pin_host_git(root)
    repo = root / "repo"
    repo.mkdir()
    init_repo(repo)
    (repo / "included.txt").write_text("v1\n", encoding="utf-8")
    script = repo / "script.sh"
    script.write_text("#!/bin/sh\n", encoding="utf-8")
    script.chmod(0o755)
    (repo / "dangling").symlink_to("no-such-target")
    (repo / "widget").write_text("i am a file\n", encoding="utf-8")
    (repo / "sub").mkdir()
    (repo / "sub" / "keep.txt").write_text("keep\n", encoding="utf-8")
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    excluded.mkdir(parents=True)
    (excluded / "evidence.txt").write_text("heavy\n", encoding="utf-8")
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "template")
    template = git(repo, "rev-parse", "HEAD")
    (repo / "included.txt").write_text("v2\n", encoding="utf-8")
    (repo / "widget").unlink()
    (repo / "widget").mkdir()
    (repo / "widget" / "item.txt").write_text("now a dir\n", encoding="utf-8")
    git(repo, "add", "-A")
    git(repo, "commit", "-m", "base")
    pattern = root / "seat-sparse.pattern"
    pattern.write_text(PATTERN_TEXT, encoding="utf-8")
    return repo.resolve(), template, git(repo, "rev-parse", "HEAD"), pattern


def write_config(
    root: Path,
    repo: Path,
    pattern: Path,
    *,
    cow: bool | str | None,
    seats: int = 4,
    refresh_fraction: float | None = None,
) -> Path:
    payload: dict = {
        "worktrees_per_repo": seats,
        "seat_sparse_pattern_files": {str(repo): str(pattern)},
    }
    if cow is not None:
        payload["seat_cow_templates"] = {str(repo): cow}
    if refresh_fraction is not None:
        payload["seat_cow_template_refresh_fraction"] = {
            str(repo): refresh_fraction
        }
    config = root / "capacity.local.json"
    config.write_text(json.dumps(payload), encoding="utf-8")
    return config


@contextlib.contextmanager
def isolated(root: Path, config: Path):
    pin_host_git(root)
    keys = {
        "GOALFLIGHT_CAPACITY_CONF": str(config),
        "GOALFLIGHT_STATE_DIR": str(root / "state"),
        "GOALFLIGHT_JOURNAL_DIR": str(root / "journal"),
        "GOALFLIGHT_WAKE_LEDGER": str(root / "wake-ledger"),
        "GOALFLIGHT_MESSAGES_DIR": str(root / "messages"),
        "GOALFLIGHT_TASK_STORE": str(root / "task-store"),
        "GOALFLIGHT_TASK_STORE_DIR": str(root / "task-store"),
        "GOALFLIGHT_PIDFILE_DIR": str(root / "pids"),
        "GOAL_FLIGHT_PIDFILE_DIR": str(root / "pids"),
        "GIT_CONFIG_GLOBAL": os.environ["GIT_CONFIG_GLOBAL"],
        "GIT_CONFIG_SYSTEM": os.environ["GIT_CONFIG_SYSTEM"],
        "GIT_ATTR_NOSYSTEM": os.environ["GIT_ATTR_NOSYSTEM"],
        "XDG_CONFIG_HOME": os.environ["XDG_CONFIG_HOME"],
    }
    for key, value in keys.items():
        if key in {
            "GOALFLIGHT_CAPACITY_CONF",
            "GIT_CONFIG_GLOBAL",
            "GIT_CONFIG_SYSTEM",
            "GIT_ATTR_NOSYSTEM",
        }:
            continue
        Path(value).mkdir(parents=True, exist_ok=True)
    prior = {key: os.environ.get(key) for key in keys}
    os.environ.update(keys)
    try:
        yield
    finally:
        for key, value in prior.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def require_clonefile(path: Path) -> None:
    supported, reason, _fstype = cow.clonefile_support(path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")


def enable_generation_copy_on_non_apfs(
    patch: pytest.MonkeyPatch, repo: Path,
) -> bool:
    supported, _reason, _filesystem = cow.clonefile_support(repo)
    if supported:
        return True

    patch.setattr(
        cow,
        "clonefile_support",
        lambda *_args, **_kwargs: (True, None, None),
    )

    def copy_payload(source: Path, destination: Path, **_kwargs) -> str:
        shutil.copytree(source, destination, dirs_exist_ok=True, symlinks=True)
        return "full-copy"

    patch.setattr(cow, "clone_tree_payload", copy_payload)
    return False


def make_nested_attribute_repo(root: Path) -> tuple[Path, str, Path]:
    repo, _base, pattern = make_sparse_repo(root)
    nested = repo / "nested"
    nested.mkdir()
    (nested / "payload.txt").write_bytes(b"nested\n")
    git(repo, "add", "--", "nested/payload.txt")
    git(repo, "commit", "-m", "add nested payload")
    return repo, git(repo, "rev-parse", "HEAD"), pattern


def manifest(root: Path) -> list[tuple]:
    rows: list[tuple] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(name for name in dirnames if name != ".git")
        base = Path(dirpath)
        rel_base = base.relative_to(root)
        for name in list(dirnames):
            path = base / name
            if path.is_symlink():
                rel = (rel_base / name).as_posix()
                rows.append(("symlink", rel, os.readlink(path)))
                dirnames.remove(name)
        for name in sorted(filenames):
            if rel_base == Path(".") and name == ".git":
                continue
            path = base / name
            rel = name if rel_base == Path(".") else (rel_base / name).as_posix()
            if path.is_symlink():
                rows.append(("symlink", rel, os.readlink(path)))
            else:
                rows.append(
                    (
                        "file",
                        rel,
                        path.read_bytes(),
                        stat.S_IMODE(path.stat().st_mode),
                    )
                )
    return sorted(rows)


def sparse_tags(worktree: Path) -> list[str]:
    return sorted(git(worktree, "ls-files", "-t").splitlines())


def index_entries(worktree: Path) -> list[str]:
    return sorted(git(worktree, "ls-files", "-s").splitlines())


def listed_worktrees(repo: Path) -> list[str]:
    paths = []
    for line in git(repo, "worktree", "list", "--porcelain").splitlines():
        if line.startswith("worktree "):
            paths.append(str(Path(line.split(" ", 1)[1]).resolve()))
    return paths


def template_root(repo: Path) -> Path:
    return cow.templates_root(repo)


def admin_names(repo: Path) -> list[str]:
    common = Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
    root = common / "worktrees"
    if not root.is_dir():
        return []
    return sorted(path.name for path in root.iterdir())


def plain_sparse_seat(repo: Path, dest: Path, branch: str, commit: str, pattern: Path) -> None:
    git(repo, "worktree", "add", "--no-checkout", "-b", branch, str(dest), commit)
    git(dest, "config", "--worktree", "core.sparseCheckout", "true")
    git(
        dest,
        "sparse-checkout",
        "set",
        "--no-cone",
        "--stdin",
        input_text=pattern.read_text(encoding="utf-8"),
    )
    git(
        dest,
        "-c",
        "submodule.recurse=false",
        "checkout",
        "--no-overwrite-ignore",
        "-f",
        branch,
    )


def install_hook(root: Path, repo: Path, body: str) -> Path:
    hooks = root / "hooks"
    hooks.mkdir(exist_ok=True)
    script = hooks / "post-checkout"
    script.write_text(body, encoding="utf-8")
    script.chmod(0o755)
    git(repo, "config", "core.hooksPath", str(hooks))
    return root / "hook.log"


def hook_count(log: Path, worktree: Path) -> int:
    if not log.is_file():
        return 0
    target = str(worktree.resolve())
    count = 0
    for line in log.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if text and str(Path(text).resolve()) == target:
            count += 1
    return count


def assert_same_seat(actual: Path, expected: Path, commit: str) -> None:
    assert git(actual, "rev-parse", "HEAD") == commit
    assert git(expected, "rev-parse", "HEAD") == commit
    assert manifest(actual) == manifest(expected)
    assert sparse_tags(actual) == sparse_tags(expected)
    assert index_entries(actual) == index_entries(expected)
    assert not (actual / EXCLUDED).exists()
    assert (actual / "included.txt").is_file()


def assert_only_seat(repo: Path, seat: Path) -> None:
    assert listed_worktrees(repo) == sorted(
        [str(repo.resolve()), str(seat.resolve())]
    )
    assert admin_names(repo) == [seat.name]


class _Leases:
    def __init__(self) -> None:
        self._leases = []

    def add(self, lease):
        self._leases.append(lease)
        return lease

    def release(self) -> None:
        while self._leases:
            self._leases.pop().release()


def test_clonefile_detector_distinguishes_copy() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        src = root / "src"
        src.mkdir()
        (src / "payload.txt").write_bytes(b"xyz" * 100)
        cloned = root / "cloned"
        copied = root / "copied"
        cloned.mkdir()
        copied.mkdir()
        assert cow.clone_tree_payload(src, cloned) == "clonefile"
        result = subprocess.run(
            ["cp", "-R", "-p", "--", str(src / "payload.txt"), str(copied)],
            check=False,
        )
        assert result.returncode == 0
        assert cow._classify_clone(src, copied) == "full-copy"


@pytest.mark.parametrize("entry_count", [1, 64])
def test_template_copy_launches_one_process_for_any_entry_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entry_count: int
) -> None:
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    for index in range(entry_count):
        (source / f"payload-{index:03d}.txt").write_text(
            f"payload {index}\n", encoding="utf-8"
        )
    (source / ".git").write_text("source metadata\n", encoding="utf-8")
    (destination / ".git").write_text("seat metadata\n", encoding="utf-8")

    deadline = time.monotonic() + 30.0
    launches: list[tuple[list[str], dict]] = []

    def bounded_copy(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        launches.append((command, kwargs))
        assert command[:5] == ["cp", "-c", "-R", "-p", "--"]
        assert command[-1] == str(destination.resolve())
        assert kwargs["cwd"] == str(source.resolve())
        assert kwargs["deadline"] == deadline
        assert kwargs["pass_fds"] == (17,)
        assert kwargs["kill_process_group_on_failure"] is True
        assert kwargs["check"] is False
        for name in command[5:-1]:
            assert name != ".git"
            (destination / name).write_bytes((source / name).read_bytes())
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(
        cow.goalflight_subprocess, "run_with_deadline", bounded_copy
    )
    assert cow.clone_tree_payload(
        source, destination, deadline=deadline, pass_fds=(17,)
    ) == "full-copy"

    assert len(launches) == 1
    assert len(launches[0][0][5:-1]) == entry_count
    assert (destination / ".git").read_text(encoding="utf-8") == "seat metadata\n"


def test_clonefile_support_rejects_non_darwin() -> None:
    original = cow.sys.platform
    cow.sys.platform = "linux"
    try:
        supported, reason, fstype = cow.clonefile_support(Path("/"))
    finally:
        cow.sys.platform = original
    assert supported is False
    assert reason == "platform-not-darwin"
    assert fstype is None


@pytest.mark.parametrize("reason", ["base-changed", "tracked-changes"])
def test_intentional_reuse_skip_is_marked_in_population_report(
    tmp_path: Path, reason: str
) -> None:
    repo, base, _pattern = make_sparse_repo(tmp_path)
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), base)

    pool._report_cow_population(
        seat,
        enabled=True,
        pattern=PATTERN_TEXT,
        operation="reuse",
        cow_result=None,
        reason=reason,
    )

    report = cow.read_seat_cow_report(seat)
    assert report is not None
    assert report["population"] == "plain"
    assert report["cow_skipped"] is True
    assert report["reason"] == reason
    assert report["operation"] == "reuse"


def test_flag_off_matches_manual_sparse_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        planted = template_root(repo) / "profiles" / "leftover" / "building"
        planted.mkdir(parents=True)
        (planted / "keep.txt").write_text("stay\n", encoding="utf-8")
        config = write_config(root, repo, pattern, cow=False)
        manual = root / "manual"
        entered = {"n": 0}

        def entered_cow(*_args, **_kwargs):
            entered["n"] += 1
            raise AssertionError("flag-off seat creation entered the cow helper")

        originals = (
            cow.prepare_for_new_seat,
            cow.prime_sparse_worktree,
            cow.clone_tree_payload,
        )
        cow.prepare_for_new_seat = entered_cow
        cow.prime_sparse_worktree = entered_cow
        cow.clone_tree_payload = entered_cow
        try:
            with isolated(root, config):
                assert pool.seat_cow_enabled(repo) is False
                lease = pool.acquire_worktree_seat(repo, "flag-off", base=base)
                try:
                    plain_sparse_seat(repo, manual, "manual-off", base, pattern)
                    assert_same_seat(lease.path, manual, base)
                    assert cow.read_seat_cow_report(lease.path) is None
                    assert (planted / "keep.txt").read_text(encoding="utf-8") == "stay\n"
                    assert entered["n"] == 0
                    assert not (template_root(repo) / "locks").exists()
                finally:
                    lease.release()
        finally:
            (
                cow.prepare_for_new_seat,
                cow.prime_sparse_worktree,
                cow.clone_tree_payload,
            ) = originals


def test_invalid_flag_stays_off() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow="yes")
        with isolated(root, config):
            assert pool.seat_cow_enabled(repo) is False
            lease = pool.acquire_worktree_seat(repo, "invalid-flag", base=base)
            try:
                assert git(lease.path, "rev-parse", "HEAD") == base
                assert cow.read_seat_cow_report(lease.path) is None
                assert not (template_root(repo) / "locks").exists()
            finally:
                lease.release()


def test_absent_cow_templates_defaults_on() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, _base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=None)
        with isolated(root, config):
            assert pool.seat_cow_enabled(repo) is True


def test_missing_project_cow_entry_defaults_on() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, _base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=None)
        payload = json.loads(config.read_text(encoding="utf-8"))
        payload["seat_cow_templates"] = {str(root / "other-repo"): False}
        config.write_text(json.dumps(payload), encoding="utf-8")
        with isolated(root, config):
            assert pool.seat_cow_enabled(repo) is True


def test_cow_seat_matches_plain_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, template, base, pattern = make_transition_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n" + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n",
        )
        config = write_config(
            root, repo, pattern, cow=True, refresh_fraction=1.0
        )
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                at_template = leases.add(
                    pool.acquire_worktree_seat(repo, "cow-template", base=template)
                )
                at_base = leases.add(
                    pool.acquire_worktree_seat(repo, "cow-base", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-plain", base, pattern)
                assert_same_seat(at_base.path, manual, base)
                assert (at_base.path / "dangling").is_symlink()
                assert os.readlink(at_base.path / "dangling") == "no-such-target"
                assert not (at_base.path / "dangling").exists()
                assert (at_base.path / "widget" / "item.txt").read_text(encoding="utf-8") == (
                    "now a dir\n"
                )
                assert stat.S_IMODE((at_base.path / "script.sh").stat().st_mode) & 0o111
                assert hook_count(log, at_template.path) == 1
                assert hook_count(log, at_base.path) == 1
                assert cow.TEMPLATE_DIRNAME not in log.read_text(encoding="utf-8")
                report = cow.read_seat_cow_report(at_base.path)
                assert report is not None
                assert report["population"] == "cow"
                assert report["clone"] == "clonefile"
                assert report["template_commit"] == template
                assert report["behind"] == 13
                digest = hashlib.sha256(PATTERN_TEXT.encode("utf-8")).hexdigest()
                assert report["profile_digest"] == digest
                generation = cow.generation_payload(repo, digest, report["generation"])
                assert generation.is_dir()
                assert not (generation / ".git").exists()
                assert not (generation / "index").exists()
                assert (generation / "included.txt").read_text(encoding="utf-8") == "v1\n"
                assert (generation / "widget").is_file()
                assert (generation / "dangling").is_symlink()
                assert all(cow.TEMPLATE_DIRNAME not in path for path in listed_worktrees(repo))
            finally:
                leases.release()


def test_cow_checkout_modes_match_umask() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _template, base, pattern = make_transition_repo(root)
        git(repo, "config", "core.filemode", "false")
        config = write_config(root, repo, pattern, cow=True, seats=2)
        manual = root / "manual"
        with isolated(root, config):
            previous = os.umask(0o022)
            try:
                first = pool.acquire_worktree_seat(repo, "cow-mode-022", base=base)
                first_report = cow.read_seat_cow_report(first.path)
                assert first_report is not None and first_report["population"] == "cow"
            finally:
                os.umask(previous)

            previous = os.umask(0o077)
            try:
                plain_sparse_seat(repo, manual, "plain-mode-077", base, pattern)
                lease = pool.acquire_worktree_seat(repo, "cow-mode-077", base=base)
                try:
                    assert_same_seat(lease.path, manual, base)
                    assert stat.S_IMODE((lease.path / "included.txt").stat().st_mode) == 0o600
                    assert stat.S_IMODE((lease.path / "script.sh").stat().st_mode) == 0o700
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None and report["population"] == "cow"
                    assert report["generation"] == first_report["generation"]
                finally:
                    lease.release()
            finally:
                os.umask(previous)
                first.release()


def test_cow_normalizes_symlink_and_gitlink_only_directories() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        pin_host_git(root)
        repo = root / "repo"
        repo.mkdir()
        init_repo(repo)
        link_dir = repo / "only-link"
        link_dir.mkdir()
        (link_dir / "link").symlink_to("missing-target")
        module_dir = repo / "only-module"
        module_dir.mkdir()
        (module_dir / "mod").mkdir()
        link_oid = subprocess.run(
            ["git", "hash-object", "-w", "--stdin"],
            cwd=repo,
            input=b"missing-target", stdout=subprocess.PIPE, check=True,
        ).stdout.decode().strip()
        git(
            repo,
            "update-index",
            "--add",
            "--cacheinfo",
            f"120000,{link_oid},only-link/link",
        )
        git(repo, "commit", "--allow-empty", "-m", "gitlink target")
        gitlink_oid = git(repo, "rev-parse", "HEAD")
        git(
            repo,
            "update-index",
            "--add",
            "--cacheinfo",
            f"160000,{gitlink_oid},only-module/mod",
        )
        git(repo, "config", "core.sharedRepository", "group")
        root_mode = repo.stat().st_mode

        previous = os.umask(0o077)
        try:
            cow.normalize_checkout_modes(repo)
        finally:
            os.umask(previous)
        assert stat.S_IMODE(link_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE(module_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE((module_dir / "mod").stat().st_mode) == 0o700
        assert repo.stat().st_mode == root_mode
        if callable(getattr(os, "lchmod", None)):
            assert stat.S_IMODE(os.lstat(link_dir / "link").st_mode) == 0o700


def test_shared_repository_modes_use_plain_checkout_for_extended_values() -> None:
    for shared_mode in ("group", "true", "all", "world", "everybody", "0660", "0640"):
        for umask in (0o022, 0o077):
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                repo = make_sparse_repo(root)[0]
                base = git(repo, "rev-parse", "HEAD")
                git(repo, "config", "core.sharedRepository", shared_mode)
                config = write_config(root, repo, root / "seat-sparse.pattern", cow=True)
                reference = root / "reference"
                with isolated(root, config):
                    previous = os.umask(umask)
                    try:
                        plain = subprocess.run(
                            ["git", "worktree", "add", "--detach", str(reference), base],
                            cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                        )
                        assert plain.returncode == 0, plain.stderr.decode()
                        lease = pool.acquire_worktree_seat(
                            repo, f"shared-{shared_mode}-{umask:o}", base=base
                        )
                        try:
                            report = cow.read_seat_cow_report(lease.path)
                            assert report is not None
                            assert report["population"] == "plain"
                            assert report["reason"] == "shared-repository-mode-unsupported"
                            assert lease.path.stat().st_mode == reference.stat().st_mode
                        finally:
                            lease.release()
                    finally:
                        os.umask(previous)
                    subprocess.run(
                        ["git", "worktree", "remove", "--force", str(reference)],
                        cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    )


def test_template_reuses_after_empty_commits_until_byte_bound() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, template, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()
        with isolated(root, config):
            try:
                first = leases.add(
                    pool.acquire_worktree_seat(repo, "refresh-origin", base=template)
                )
                origin = cow.read_seat_cow_report(first.path)
                assert origin is not None
                assert origin["template_commit"] == template
                assert origin["behind"] == 0
                for index in range(40):
                    git(repo, "commit", "--allow-empty", "-m", f"pad {index}")
                at_forty = git(repo, "rev-parse", "HEAD")
                second = leases.add(
                    pool.acquire_worktree_seat(repo, "refresh-forty", base=at_forty)
                )
                reused = cow.read_seat_cow_report(second.path)
                assert reused is not None
                assert reused["population"] == "cow"
                assert reused["clone"] == "clonefile"
                assert reused["template_commit"] == template
                assert reused["behind"] == 0
                assert reused["generation"] == origin["generation"]
                git(repo, "commit", "--allow-empty", "-m", "past horizon")
                at_forty_one = git(repo, "rev-parse", "HEAD")
                third = leases.add(
                    pool.acquire_worktree_seat(repo, "refresh-forty-one", base=at_forty_one)
                )
                still_reused = cow.read_seat_cow_report(third.path)
                assert still_reused is not None
                assert still_reused["population"] == "cow"
                assert still_reused["template_commit"] == template
                assert still_reused["behind"] == 0
                assert still_reused["generation"] == origin["generation"]

                (repo / "tracked.txt").write_text("tracked\n" * 1024, encoding="utf-8")
                (repo / "included.txt").write_text("included\n" * 1024, encoding="utf-8")
                (repo / EXCLUDED).write_text("excluded\n" * 1024, encoding="utf-8")
                git(repo, "add", "--", ".")
                git(repo, "commit", "-m", "large tree diff")
                far = git(repo, "rev-parse", "HEAD")
                fourth = leases.add(
                    pool.acquire_worktree_seat(repo, "refresh-large-diff", base=far)
                )
                refreshed = cow.read_seat_cow_report(fourth.path)
                assert refreshed is not None
                assert refreshed["population"] == "cow"
                assert refreshed["template_commit"] == far
                assert refreshed["behind"] == 0
                assert refreshed["generation"] != origin["generation"]
                assert git(fourth.path, "rev-parse", "HEAD") == far
                assert not (fourth.path / EXCLUDED).exists()
                old = cow.generation_payload(
                    repo, origin["profile_digest"], origin["generation"]
                )
                assert not old.exists()
                new = cow.generation_payload(
                    repo, refreshed["profile_digest"], refreshed["generation"]
                )
                assert new.is_dir()
                assert not (new / ".git").exists()
            finally:
                leases.release()


def test_equal_commits_skip_byte_measurement() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()
        with isolated(root, config):
            try:
                first = leases.add(
                    pool.acquire_worktree_seat(repo, "equal-origin", base=base)
                )
                initial = cow.read_seat_cow_report(first.path)
                assert initial is not None

                def unexpected_measurement(*args, **kwargs):
                    raise AssertionError("equal commits must skip byte measurement")

                real_measurement = cow._tree_diff_bytes
                cow._tree_diff_bytes = unexpected_measurement
                try:
                    second = leases.add(
                        pool.acquire_worktree_seat(repo, "equal-reuse", base=base)
                    )
                finally:
                    cow._tree_diff_bytes = real_measurement

                reused = cow.read_seat_cow_report(second.path)
                assert reused is not None
                assert reused["population"] == "cow"
                assert reused["generation"] == initial["generation"]
                assert reused["behind"] == 0
            finally:
                leases.release()


def test_zero_byte_template_does_not_rebuild_repeatedly() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        pin_host_git(root)
        repo = root / "repo"
        repo.mkdir()
        init_repo(repo)
        (repo / "empty.txt").write_bytes(b"")
        excluded = repo / EXCLUDED
        excluded.parent.mkdir(parents=True)
        excluded.write_text("excluded\n", encoding="utf-8")
        git(repo, "add", "--", ".")
        git(repo, "commit", "-m", "zero-byte template")
        older = git(repo, "rev-parse", "HEAD")
        pattern = root / "seat-sparse.pattern"
        pattern.write_text(PATTERN_TEXT, encoding="utf-8")
        config = write_config(root, repo, pattern, cow=True)
        git(repo, "commit", "--allow-empty", "-m", "same empty tree")
        newer = git(repo, "rev-parse", "HEAD")

        materialized: list[str] = []
        real_materialize = cow._materialize_sparse_payload

        def count_materialize(project_root, payload, private, commit, pattern, **kwargs):
            materialized.append(commit)
            return real_materialize(project_root, payload, private, commit, pattern, **kwargs)

        cow._materialize_sparse_payload = count_materialize
        measurements: list[tuple[str, str, tuple[int, int] | None]] = []
        real_measurement = cow._tree_diff_bytes

        def record_measurement(project_root, template_commit, base_commit, pattern, **kwargs):
            result = real_measurement(
                project_root, template_commit, base_commit, pattern, **kwargs
            )
            measurements.append((template_commit, base_commit, result))
            return result

        cow._tree_diff_bytes = record_measurement
        try:
            with isolated(root, config):
                assert cow.prepare_for_new_seat(
                    repo, base_commit=older, pattern=PATTERN_TEXT
                ) is None
                profile = cow.profile_dir(repo, cow.profile_digest(PATTERN_TEXT))
                generation_id = (profile / "current").read_text(encoding="utf-8").strip()
                assert generation_id
                assert cow.prepare_for_new_seat(
                    repo, base_commit=newer, pattern=PATTERN_TEXT
                ) is None
                assert (profile / "current").read_text(encoding="utf-8").strip() == generation_id
                assert any(
                    old == older and new == newer and diff == (0, 0)
                    for old, new, diff in measurements
                )
                generation = cow.open_usable_generation(
                    repo, base_commit=newer, pattern=PATTERN_TEXT
                )
                assert generation is not None
                assert generation.gen_id == generation_id
                assert generation.behind == 0
                generation.release()
                assert cow.prepare_for_new_seat(
                    repo, base_commit=newer, pattern=PATTERN_TEXT
                ) is None
                assert (profile / "current").read_text(encoding="utf-8").strip() == generation_id
                assert materialized == [older]
        finally:
            cow._materialize_sparse_payload = real_materialize
            cow._tree_diff_bytes = real_measurement


def test_divergent_bases_reuse_one_generation() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(
            root,
            repo,
            root / "seat-sparse.pattern",
            cow=True,
            refresh_fraction=1.0,
        )
        branches = (
            ("divergent-a", Path("tracked.txt"), "branch a\n"),
            ("divergent-b", Path("included.txt"), "branch b\n"),
            ("divergent-c", EXCLUDED, "branch c\n"),
        )
        commits = []
        for name, relative, content in branches:
            git(repo, "checkout", "-b", name, base)
            target = repo / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
            git(repo, "add", "--", str(relative))
            git(repo, "commit", "-m", name)
            commits.append(git(repo, "rev-parse", "HEAD"))
        git(repo, "checkout", "main")

        materialized: list[str] = []
        real_materialize = cow._materialize_sparse_payload

        def count_materialize(project_root, payload, private, commit, pattern, **kwargs):
            materialized.append(commit)
            return real_materialize(project_root, payload, private, commit, pattern, **kwargs)

        cow._materialize_sparse_payload = count_materialize
        leases = _Leases()
        try:
            with isolated(root, config):
                digest = cow.profile_digest(PATTERN_TEXT)
                generation_id = None
                for index, commit in enumerate(commits):
                    lease = leases.add(
                        pool.acquire_worktree_seat(
                            repo, f"divergent-seat-{index}", base=commit
                        )
                    )
                    manual = root / f"manual-divergent-{index}"
                    plain_sparse_seat(
                        repo, manual, f"manual-divergent-{index}", commit, pattern
                    )
                    assert_same_seat(lease.path, manual, commit)
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None
                    assert report["population"] == "cow"
                    assert report["behind"] is not None
                    if generation_id is None:
                        generation_id = report["generation"]
                        assert report["template_commit"] == commits[0]
                    else:
                        assert report["generation"] == generation_id
                        assert report["template_commit"] == commits[0]
                    generation = cow.open_usable_generation(
                        repo, base_commit=commit, pattern=PATTERN_TEXT
                    )
                    assert generation is not None
                    assert generation.gen_id == generation_id
                    assert generation.behind == report["behind"]
                    generation.release()
                assert materialized == [commits[0]]
        finally:
            leases.release()
            cow._materialize_sparse_payload = real_materialize


def test_older_base_reuses_current_generation() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, older, pattern = make_sparse_repo(root)
        config = write_config(
            root,
            repo,
            root / "seat-sparse.pattern",
            cow=True,
            refresh_fraction=1.0,
        )
        (repo / "tracked.txt").write_text("newer\n", encoding="utf-8")
        git(repo, "add", "--", "tracked.txt")
        git(repo, "commit", "-m", "newer base")
        newer = git(repo, "rev-parse", "HEAD")
        leases = _Leases()
        with isolated(root, config):
            try:
                newer_seat = leases.add(
                    pool.acquire_worktree_seat(repo, "older-template", base=newer)
                )
                initial = cow.read_seat_cow_report(newer_seat.path)
                assert initial is not None
                assert initial["population"] == "cow"
                generation_id = initial["generation"]
                older_seat = leases.add(
                    pool.acquire_worktree_seat(repo, "older-base", base=older)
                )
                manual = root / "manual-older"
                plain_sparse_seat(repo, manual, "manual-older", older, pattern)
                assert_same_seat(older_seat.path, manual, older)
                report = cow.read_seat_cow_report(older_seat.path)
                assert report is not None
                assert report["population"] == "cow"
                assert report["template_commit"] == newer
                assert report["generation"] == generation_id
                assert report["behind"] == len(b"base\n")
                generation = cow.open_usable_generation(
                    repo, base_commit=older, pattern=PATTERN_TEXT
                )
                assert generation is not None
                assert generation.gen_id == generation_id
                assert generation.behind == report["behind"]
                generation.release()
            finally:
                leases.release()


def test_stale_generation_rebuilds_before_fresh_seat_clone() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        pin_host_git(root)
        repo = root / "repo"
        repo.mkdir()
        init_repo(repo)
        for index in range(8):
            (repo / f"file-{index}.bin").write_bytes(bytes([index]) * 65536)
        excluded = repo / EXCLUDED
        excluded.parent.mkdir(parents=True)
        excluded.write_bytes(b"excluded from sparse seat\n")
        git(repo, "add", "--", ".")
        git(repo, "commit", "-m", "template tree")
        base = git(repo, "rev-parse", "HEAD")
        pattern_text = PATTERN_TEXT
        pattern = root / "seat-sparse.pattern"
        pattern.write_text(pattern_text, encoding="utf-8")
        config = write_config(root, repo, pattern, cow=True)

        (repo / "file-0.bin").write_bytes(b"changed" * 100_000)
        for index in range(2, 8):
            (repo / f"file-{index}.bin").unlink()
        git(repo, "add", "-A")
        git(repo, "commit", "-m", "far ahead tree")
        far = git(repo, "rev-parse", "HEAD")
        diff = cow._tree_diff_bytes(repo, base, far, pattern_text)
        assert diff == (
            700_000,
            700_000 + 65536,
        )
        assert diff[0] < diff[1]
        assert diff[0] > diff[1] * cow.DEFAULT_TEMPLATE_REFRESH_FRACTION

        real_clone = cow.clone_tree_payload
        clones: list[tuple[Path, Path, str]] = []

        def record_clone(src: Path, dst: Path, **kwargs) -> str:
            kind = real_clone(src, dst, **kwargs)
            clones.append((src, dst, kind))
            return kind

        cow.clone_tree_payload = record_clone
        try:
            with isolated(root, config):
                assert cow.prepare_for_new_seat(
                    repo, base_commit=base, pattern=pattern_text
                ) is None
                profile = cow.profile_dir(repo, cow.profile_digest(pattern_text))
                old_id = (profile / "current").read_text(encoding="utf-8").strip()
                old_payload = cow.generation_payload(repo, cow.profile_digest(pattern_text), old_id)
                stale = cow.open_usable_generation(
                    repo, base_commit=far, pattern=pattern_text
                )
                if stale is not None:
                    stale.release()
                assert stale is None
                lease = pool.acquire_worktree_seat(
                    repo, "fresh-after-stale-template", base=far
                )
                try:
                    new_id = (profile / "current").read_text(encoding="utf-8").strip()
                    new_payload = cow.generation_payload(
                        repo, cow.profile_digest(pattern_text), new_id
                    )
                    assert new_id != old_id
                    assert not old_payload.exists()
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None
                    assert report["population"] == "cow"
                    assert report["template_commit"] == far
                    assert report["generation"] == new_id
                    assert not (lease.path / EXCLUDED).exists()
                    assert len(clones) == 2
                    assert clones[0][0] == old_payload
                    assert clones[0][2] == "clonefile"
                    assert clones[1][0] == new_payload
                    assert clones[1][1] == lease.path
                    assert clones[1][2] == "clonefile"
                    for name in ("file-0.bin", "file-1.bin"):
                        template_clone_id = cow._clone_id(
                            new_payload / name
                        )
                        seat_clone_id = cow._clone_id(lease.path / name)
                        assert template_clone_id is not None
                        assert seat_clone_id == template_clone_id
                    assert (new_payload / "file-0.bin").read_bytes() == b"changed" * 100_000
                    assert sorted(path.name for path in new_payload.iterdir()) == [
                        "file-0.bin", "file-1.bin"
                    ]
                finally:
                    lease.release()
        finally:
            cow.clone_tree_payload = real_clone


def test_default_refresh_fraction_reuses_small_sparse_diff() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        (repo / "padding.bin").write_bytes(b"x" * 1_048_576)
        git(repo, "add", "padding.bin")
        git(repo, "commit", "-m", "large sparse tree")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        (repo / "included.txt").write_text("changed\n", encoding="utf-8")
        git(repo, "add", "included.txt")
        git(repo, "commit", "-m", "small sparse diff")
        target = git(repo, "rev-parse", "HEAD")
        diff = cow._tree_diff_bytes(repo, base, target, PATTERN_TEXT)
        assert diff is not None
        assert diff[0] <= diff[1] * cow.DEFAULT_TEMPLATE_REFRESH_FRACTION
        leases = _Leases()
        with isolated(root, config):
            try:
                initial = leases.add(
                    pool.acquire_worktree_seat(repo, "fraction-origin", base=base)
                )
                initial_report = cow.read_seat_cow_report(initial.path)
                assert initial_report is not None
                target_seat = leases.add(
                    pool.acquire_worktree_seat(
                        repo, "fraction-target", base=target
                    )
                )
                target_report = cow.read_seat_cow_report(target_seat.path)
                assert target_report is not None
                assert target_report["population"] == "cow"
                assert target_report["template_commit"] == base
                assert target_report["generation"] == initial_report["generation"]
                assert target_report["behind"] == len(b"changed\n")
                generation = cow.open_usable_generation(
                    repo, base_commit=target, pattern=PATTERN_TEXT
                )
                assert generation is not None
                try:
                    assert generation.gen_id == initial_report["generation"]
                    assert generation.behind == diff[0]
                finally:
                    generation.release()
            finally:
                leases.release()


def test_large_template_refresh_shares_unchanged_files() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        shared = repo / "shared.bin"
        changed = repo / "changed.bin"
        shared.write_bytes(b"s" * 2_097_152)
        changed.write_bytes(b"a" * 65_536)
        git(repo, "add", "shared.bin", "changed.bin")
        git(repo, "commit", "-m", "large template refresh base")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()

        with isolated(root, config):
            try:
                first = leases.add(
                    pool.acquire_worktree_seat(repo, "large-refresh-origin", base=base)
                )
                first_report = cow.read_seat_cow_report(first.path)
                assert first_report is not None
                assert first_report["population"] == "cow"
                shared_id = cow._clone_id(first.path / "shared.bin")
                assert shared_id is not None

                changed.write_bytes(b"b" * 65_536)
                git(repo, "add", "changed.bin")
                git(repo, "commit", "-m", "large template refresh target")
                target = git(repo, "rev-parse", "HEAD")
                diff = cow._tree_diff_bytes(repo, base, target, PATTERN_TEXT)
                assert diff is not None
                assert diff[0] > diff[1] * cow.DEFAULT_TEMPLATE_REFRESH_FRACTION

                second = leases.add(
                    pool.acquire_worktree_seat(
                        repo, "large-refresh-target", base=target
                    )
                )
                second_report = cow.read_seat_cow_report(second.path)
                assert second_report is not None
                assert second_report["population"] == "cow"
                assert second_report["template_commit"] == target
                assert second_report["generation"] != first_report["generation"]
                payload = cow.generation_payload(
                    repo, second_report["profile_digest"], second_report["generation"]
                )
                assert not cow.generation_payload(
                    repo, first_report["profile_digest"], first_report["generation"]
                ).exists()
                assert cow._clone_id(payload / "shared.bin") == shared_id
                assert cow._clone_id(second.path / "shared.bin") == shared_id
            finally:
                leases.release()


def test_project_refresh_fraction_resolves_configured_path_aliases() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, _base, pattern = make_sparse_repo(root)
        config = write_config(
            root, repo, pattern, cow=True, refresh_fraction=0.7
        )
        payload = json.loads(config.read_text(encoding="utf-8"))
        payload["seat_cow_template_refresh_fraction"] = {
            f"{repo}/": 0.7
        }
        config.write_text(json.dumps(payload), encoding="utf-8")

        with isolated(root, config):
            assert cow._template_refresh_fraction(repo) == 0.7


def test_refresh_templates_cli_publishes_default_branch_head() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        with isolated(root, config):
            assert cow.prepare_for_new_seat(
                repo, base_commit=base, pattern=PATTERN_TEXT
            ) is None
            digest = cow.profile_digest(PATTERN_TEXT)
            profile = cow.profile_dir(repo, digest)
            old_id = (profile / "current").read_text(encoding="utf-8").strip()
            old_payload = cow.generation_payload(repo, digest, old_id)

            (repo / "included.txt").write_text("head target\n", encoding="utf-8")
            git(repo, "add", "included.txt")
            git(repo, "commit", "-m", "advance default branch")
            head = git(repo, "rev-parse", "HEAD")
            git(repo, "update-ref", "refs/remotes/origin/train", head)
            git(
                repo,
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/train",
            )

            assert pool.main(
                ["refresh-seat-cow-templates", "--project-root", str(repo)]
            ) == 0

            new_id = (profile / "current").read_text(encoding="utf-8").strip()
            meta = json.loads(
                (profile / "gens" / new_id / "meta.json").read_text(
                    encoding="utf-8"
                )
            )
            assert new_id != old_id
            assert meta["commit"] == head
            assert not old_payload.exists()


def test_dirty_template_is_never_published() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n" + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n",
        )
        config = write_config(root, repo, pattern, cow=True)
        real = cow._git_ok

        def dirty_status(cwd, *args, **kwargs):
            if "status" in args:
                target = Path(cwd)
                (target / "leak.ignored").write_text("x\n", encoding="utf-8")
                (target / "UNTRACKED-LEAK.txt").write_text("y\n", encoding="utf-8")
            return real(cwd, *args, **kwargs)

        cow._git_ok = dirty_status
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "dirty-template", base=base)
                try:
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None
                    assert report["population"] == "plain"
                    assert str(report["reason"]).startswith("template-not-pristine")
                    assert git(lease.path, "rev-parse", "HEAD") == base
                    assert git(lease.path, "status", "--porcelain") == ""
                    assert not (lease.path / EXCLUDED).exists()
                    assert not (lease.path / "leak.ignored").exists()
                    assert not (lease.path / "UNTRACKED-LEAK.txt").exists()
                    assert hook_count(log, lease.path) == 1
                    assert cow.TEMPLATE_DIRNAME not in log.read_text(encoding="utf-8")
                    profile = template_root(repo)
                    assert not any(profile.rglob("current"))
                    assert not any(profile.rglob("leak.ignored"))
                    assert not any(profile.rglob("UNTRACKED-LEAK.txt"))
                finally:
                    lease.release()
        finally:
            cow._git_ok = real


def test_ignored_payload_junk_falls_back_without_inheriting_it() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitignore").write_text("leak.ignored\n", encoding="utf-8")
        git(repo, "add", "--", ".gitignore")
        git(repo, "commit", "-m", "ignore payload junk")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()
        try:
            with isolated(root, config):
                source = leases.add(
                    pool.acquire_worktree_seat(repo, "payload-origin", base=base)
                )
                source_report = cow.read_seat_cow_report(source.path)
                assert source_report is not None
                assert source_report["population"] == "cow"
                payload = cow.generation_payload(
                    repo,
                    source_report["profile_digest"],
                    source_report["generation"],
                )
                (payload / "leak.ignored").write_text("template junk\n", encoding="utf-8")

                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "payload-junk", base=base)
                )
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("template-not-pristine")
                assert not (seat.path / "leak.ignored").exists()
                assert git(
                    seat.path, "status", "--porcelain", "--ignored", "--untracked-files=all"
                ) == ""
        finally:
            leases.release()


def _assert_plain_fallback(repo: Path, lease, base: str, reason_prefix: str) -> None:
    report = cow.read_seat_cow_report(lease.path)
    assert report is not None, "fallback did not record evidence"
    assert report["population"] == "plain"
    assert str(report["reason"]).startswith(reason_prefix)
    assert git(lease.path, "rev-parse", "HEAD") == base
    assert git(lease.path, "status", "--porcelain") == ""
    assert (lease.path / "included.txt").is_file()
    assert not (lease.path / EXCLUDED).exists()
    assert not (lease.path / "LEAKED-COW.txt").exists()
    assert_only_seat(repo, lease.path)


def test_flag_off_does_not_reprobe_branch() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=False)
        calls = {"n": 0}
        real = pool._git_proc

        def counting(cwd, *args, **kwargs):
            if args[:1] == ("show-ref",):
                calls["n"] += 1
            return real(cwd, *args, **kwargs)

        pool._git_proc = counting
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "flag-off-probe", base=base)
                try:
                    assert calls["n"] == 1
                    assert git(lease.path, "rev-parse", "HEAD") == base
                    assert cow.read_seat_cow_report(lease.path) is None
                finally:
                    lease.release()
        finally:
            pool._git_proc = real


def test_fallback_keeps_the_seat_without_a_second_probe() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        calls = {"n": 0}
        real_proc = pool._git_proc
        real_clone = cow.clone_tree_payload

        def counting(cwd, *args, **kwargs):
            if args[:1] == ("show-ref",):
                calls["n"] += 1
            return real_proc(cwd, *args, **kwargs)

        def contaminate(src: Path, dst: Path, **_kwargs) -> str:
            (dst / "LEAKED-COW.txt").write_text("leak\n", encoding="utf-8")
            raise OSError("injected clone failure")

        pool._git_proc = counting
        cow.clone_tree_payload = contaminate
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "reprobe", base=base)
                try:
                    assert calls["n"] == 1
                    assert lease.path.name == "s-1"
                    _assert_plain_fallback(repo, lease, base, "clone-copy-failed")
                    assert pool._repo_clean_report(repo).clean
                    assert not any(
                        "discard" in path.name for path in lease.path.parent.iterdir()
                    )
                finally:
                    lease.release()
        finally:
            pool._git_proc = real_proc
            cow.clone_tree_payload = real_clone


def test_clone_failure_falls_back_without_residue() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        real = cow.clone_tree_payload
        stale_path: dict[str, Path] = {}

        def contaminate(src: Path, dst: Path, **_kwargs) -> str:
            (dst / "LEAKED-COW.txt").write_text("leak\n", encoding="utf-8")
            common = Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
            stale = common / "worktrees" / "stale-foreign"
            stale.mkdir(parents=True, exist_ok=True)
            # A present, already-known checkout stays inside the clean gate.
            # checkout_missing would refuse the plain re-add on this base.
            (stale / "gitdir").write_text(
                str(repo.resolve() / ".git") + "\n", encoding="utf-8"
            )
            (stale / "commondir").write_text("../..\n", encoding="utf-8")
            stale_path["path"] = stale
            raise OSError("injected clone failure")

        removes: list[tuple[str, ...]] = []
        real_proc = pool._git_proc

        def spy(cwd, *args, **kwargs):
            if len(args) >= 2 and args[0] == "worktree" and args[1] == "remove":
                removes.append(tuple(args))
            return real_proc(cwd, *args, **kwargs)

        cow.clone_tree_payload = contaminate
        pool._git_proc = spy
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "clone-fail", base=base)
                try:
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None
                    assert report["population"] == "plain"
                    assert str(report["reason"]).startswith("clone-copy-failed")
                    assert git(lease.path, "rev-parse", "HEAD") == base
                    assert not (lease.path / "LEAKED-COW.txt").exists()
                    assert lease.path.name == "s-1"
                    assert stale_path["path"].is_dir()
                    assert cow.TEMPLATE_DIRNAME not in " ".join(listed_worktrees(repo))
                    assert removes == []
                    assert pool._repo_clean_report(repo).clean
                    assert not any(
                        "discard" in path.name for path in lease.path.parent.iterdir()
                    )
                finally:
                    lease.release()
        finally:
            cow.clone_tree_payload = real
            pool._git_proc = real_proc


def test_read_tree_failure_falls_back_without_residue() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        real = pool._git

        def fail_read_tree(cwd: Path, *args: str, **kwargs):
            if "read-tree" in args:
                raise pool.WorktreeSeatError("injected read-tree failure")
            return real(cwd, *args, **kwargs)

        pool._git = fail_read_tree
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "read-tree-fail", base=base)
                try:
                    _assert_plain_fallback(repo, lease, base, "git-error")
                finally:
                    lease.release()
        finally:
            pool._git = real


def test_missing_template_falls_back_without_residue() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        real = cow.prepare_for_new_seat

        def fail_build(*_args, **_kwargs):
            return "template-build-failed: injected"

        cow.prepare_for_new_seat = fail_build
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "no-template", base=base)
                try:
                    _assert_plain_fallback(repo, lease, base, "template-build-failed")
                    profile = template_root(repo)
                    if profile.exists():
                        assert not any(profile.rglob("current"))
                finally:
                    lease.release()
        finally:
            cow.prepare_for_new_seat = real


def test_non_apfs_falls_back_without_residue() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        real = cow.clonefile_support

        def not_apfs(_path: Path):
            return False, "filesystem-not-apfs: nfs", "nfs"

        cow.clonefile_support = not_apfs
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "not-apfs", base=base)
                try:
                    _assert_plain_fallback(repo, lease, base, "filesystem-not-apfs")
                    assert not template_root(repo).exists()
                finally:
                    lease.release()
        finally:
            cow.clonefile_support = real


def test_missing_clone_id_is_full_copy() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        src = root / "src"
        src.mkdir()
        (src / "small.txt").write_bytes(b"xyz")
        dst = root / "dst"
        dst.mkdir()
        real = cow._clone_id
        cow._clone_id = lambda _path: None
        try:
            assert cow.clone_tree_payload(src, dst) == "full-copy"
        finally:
            cow._clone_id = real


def test_flag_key_uses_resolved_repo_path() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, _base, _pattern = make_sparse_repo(root)
        link = root / "repo-link"
        link.symlink_to(repo)
        config = root / "capacity.local.json"
        config.write_text(
            json.dumps({"worktrees_per_repo": 2, "seat_cow_templates": {str(link): True}}),
            encoding="utf-8",
        )
        with isolated(root, config):
            assert pool.seat_cow_enabled(repo) is True
            assert pool.seat_cow_enabled(link) is True
        config.write_text(
            json.dumps({"seat_cow_templates": {str(repo): True, str(link): False}}),
            encoding="utf-8",
        )
        stderr = io.StringIO()
        with isolated(root, config):
            with contextlib.redirect_stderr(stderr):
                assert pool.seat_cow_enabled(repo) is False
        assert "conflicting values" in stderr.getvalue()


def test_template_prepare_profile_lock_obeys_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        digest = cow.profile_digest(PATTERN_TEXT)
        lock = cow.profile_lock_path(repo, digest)
        common_dir = pool._git_common_dir(repo)
        common_dir_deadlines: list[float | None] = []

        def quick_common_dir(
            _cwd: Path, *, deadline: float | None = None, **_kwargs
        ) -> Path:
            common_dir_deadlines.append(deadline)
            return common_dir

        monkeypatch.setattr(pool, "_git_common_dir", quick_common_dir)
        monkeypatch.setattr(cow, "_checkout_attributes", lambda *_args, **_kwargs: "")
        lock.parent.mkdir(parents=True, exist_ok=True)
        held_fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(held_fd, fcntl.LOCK_EX)
        started = time.monotonic()
        try:
            with isolated(root, config):
                reason = cow.prepare_for_new_seat(
                    repo,
                    base_commit=base,
                    pattern=PATTERN_TEXT,
                    deadline=started + 0.15,
                )
        finally:
            fcntl.flock(held_fd, fcntl.LOCK_UN)
            os.close(held_fd)
        assert time.monotonic() - started < 1.0
        assert common_dir_deadlines == [started + 0.15]
        assert reason is not None and "template lock deadline expired" in reason


def test_template_copy_obeys_population_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    fake_bin = tmp_path / "bin"
    source.mkdir()
    destination.mkdir()
    fake_bin.mkdir()
    (source / "payload").write_text("payload", encoding="utf-8")
    fake_cp = fake_bin / "cp"
    fake_cp.write_text("#!/bin/sh\nsleep 30\n", encoding="utf-8")
    fake_cp.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ['PATH']}")
    deadline = time.monotonic() + 0.2
    started = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        cow.clone_tree_payload(
            source, destination, deadline=deadline, pass_fds=()
        )
    assert time.monotonic() - started < 2.0


def test_retired_profile_keeps_lock_inode_and_drops_crashed_staging() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        common = Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
        stale = common / "worktrees" / "stale-foreign"
        stale.mkdir(parents=True)
        (stale / "gitdir").write_text(str(repo.resolve() / ".git") + "\n", encoding="utf-8")
        (stale / "commondir").write_text("../..\n", encoding="utf-8")
        digest = hashlib.sha256(PATTERN_TEXT.encode("utf-8")).hexdigest()
        crashed = cow.profile_dir(repo, digest) / "building" / "gen-crashed"
        crashed.mkdir(parents=True)
        (crashed / "LEAKED-STAGING.txt").write_text("x\n", encoding="utf-8")
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()
        try:
            with isolated(root, config):
                first = leases.add(
                    pool.acquire_worktree_seat(repo, "profile-first", base=base)
                )
                report = cow.read_seat_cow_report(first.path)
                assert report is not None
                assert report["population"] == "cow"
                assert report["profile_digest"] == digest
                assert not crashed.exists()
                assert stale.is_dir()
                assert "gen-crashed" not in admin_names(repo)
                lock = cow.profile_lock_path(repo, digest)
                inode = lock.stat().st_ino
                pattern.write_text(PATTERN_TEXT + "!/unconfigured-name\n", encoding="utf-8")
                second = leases.add(
                    pool.acquire_worktree_seat(repo, "profile-second", base=base)
                )
                later = cow.read_seat_cow_report(second.path)
                assert later is not None
                assert later["population"] == "cow"
                assert later["profile_digest"] != digest
                reader_lock = cow.generation_lock_path(
                    repo, digest, report["generation"]
                )
                assert not cow.profile_dir(repo, digest).exists()
                assert not reader_lock.exists()
                assert lock.stat().st_ino == inode
                first_fd = os.open(lock, os.O_RDWR)
                second_fd = os.open(lock, os.O_RDWR)
                try:
                    fcntl.flock(first_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(second_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(first_fd)
                    os.close(second_fd)
                assert cow.profile_dir(repo, later["profile_digest"]).is_dir()
                assert stale.is_dir()
        finally:
            leases.release()


def test_evidence_write_failure_keeps_verified_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n" + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n",
        )
        config = write_config(root, repo, pattern, cow=True)
        real = cow.write_seat_cow_report
        seen: list[str] = []

        def fail_cow_report(worktree: Path, payload: dict) -> None:
            seen.append(str(payload.get("population")))
            if payload.get("population") == "cow":
                raise OSError("injected evidence failure")
            real(worktree, payload)

        cow.write_seat_cow_report = fail_cow_report
        stderr = io.StringIO()
        try:
            with isolated(root, config):
                with contextlib.redirect_stderr(stderr):
                    lease = pool.acquire_worktree_seat(repo, "evidence-fail", base=base)
                try:
                    assert seen == ["cow"]
                    assert git(lease.path, "rev-parse", "HEAD") == base
                    assert git(lease.path, "status", "--porcelain") == ""
                    assert not (lease.path / EXCLUDED).exists()
                    assert cow.read_seat_cow_report(lease.path) is None
                    assert hook_count(log, lease.path) == 1
                    assert "evidence write failed" in stderr.getvalue()
                finally:
                    lease.release()
        finally:
            cow.write_seat_cow_report = real


def _gitdir_admin(worktree: Path) -> Path:
    text = (worktree / ".git").read_text(encoding="utf-8")
    git_dir = Path(text.split(":", 1)[1].strip())
    if not git_dir.is_absolute():
        git_dir = worktree / git_dir
    return git_dir.resolve()


def _chflags(path: Path, flag: str) -> bool:
    result = subprocess.run(
        ["chflags", flag, str(path)],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return result.returncode == 0


def _skip_reason(lease, seat_name: str) -> str:
    matches = [reason for name, reason in lease.skipped_slots if name == seat_name]
    assert matches, lease.skipped_slots
    return matches[0]


def test_repair_failure_skips_slot_without_removing_it() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n" + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n",
        )
        config = write_config(root, repo, pattern, cow=True, seats=4)
        real_clone = cow.clone_tree_payload
        real_clear = pool._clear_fresh_seat_payload
        state = {"clones": 0}

        def contaminate(src: Path, dst: Path, **_kwargs) -> str:
            state["clones"] += 1
            (dst / "LEAKED-COW.txt").write_text("leak\n", encoding="utf-8")
            raise OSError("injected clone failure")

        def fail_clear(worktree_path: Path) -> None:
            raise OSError("injected repair failure")

        cow.clone_tree_payload = contaminate
        pool._clear_fresh_seat_payload = fail_clear
        try:
            with isolated(root, config):
                with pytest.raises(pool.WorktreeSeatUnavailable) as caught:
                    pool.acquire_worktree_seat(repo, "repair-fail", base=base)
                stuck = repo / "worktrees" / "s-1"
                skipped = caught.value.skipped_slots
                assert any(
                    name == "s-1" and "operator must inspect" in reason
                    for name, reason in skipped
                ), skipped
                text = str(caught.value)
                assert "seat_preparation_failed" not in text
                assert "repo_not_clean" not in text
                assert stuck.is_dir()
                assert (stuck / ".git").is_file()
                assert (stuck / "LEAKED-COW.txt").is_file()
                admin = _gitdir_admin(stuck)
                assert admin.is_dir()
                assert (admin / "gitdir").is_file()
                assert git(stuck, "rev-parse", "--abbrev-ref", "HEAD") == (
                    pool.seat_branch_name("repair-fail")
                )
                assert hook_count(log, stuck) == 0
                assert pool._repo_clean_report(repo).clean
                assert not any("discard" in path.name for path in stuck.parent.iterdir())
                assert not (repo / "worktrees" / "s-2").exists()
        finally:
            cow.clone_tree_payload = real_clone
            pool._clear_fresh_seat_payload = real_clear


def test_undeletable_checkout_stays_put_and_keeps_the_repo_clean() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True, seats=4)
        real_clone = cow.clone_tree_payload
        state = {"clones": 0}
        flagged: list[Path] = []

        def contaminate(src: Path, dst: Path, **kwargs) -> str:
            state["clones"] += 1
            if state["clones"] == 1:
                (dst / "LEAKED-COW.txt").write_text("leak\n", encoding="utf-8")
                if not _chflags(dst, "uchg"):
                    pytest.skip("cannot mark a directory undeletable")
                flagged.append(dst)
                raise OSError("injected clone failure")
            return real_clone(src, dst, **kwargs)

        cow.clone_tree_payload = contaminate
        try:
            with isolated(root, config):
                with pytest.raises(pool.WorktreeSeatUnavailable) as caught:
                    pool.acquire_worktree_seat(repo, "uchg-checkout", base=base)
                stuck = repo / "worktrees" / "s-1"
                assert stuck.is_dir()
                assert (stuck / "LEAKED-COW.txt").is_file()
                admin = _gitdir_admin(stuck)
                assert admin.is_dir()
                assert (admin / "gitdir").is_file()
                assert not (repo / "worktrees" / "s-2").exists()
                text = str(caught.value)
                assert "operator must inspect" in text
                assert "repo_not_clean" not in text
                assert "prune" not in text
                assert pool._repo_clean_report(repo).clean
                assert not any("discard" in path.name for path in stuck.parent.iterdir())
        finally:
            cow.clone_tree_payload = real_clone
            for path in flagged:
                _chflags(path, "nouchg")


def test_undeletable_admin_file_repairs_the_same_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True, seats=4)
        real_clone = cow.clone_tree_payload
        state = {"clones": 0}
        flagged: list[Path] = []

        def contaminate(src: Path, dst: Path, **kwargs) -> str:
            state["clones"] += 1
            if state["clones"] == 1:
                (dst / "LEAKED-COW.txt").write_text("leak\n", encoding="utf-8")
                protected = _gitdir_admin(dst) / "commondir"
                if not _chflags(protected, "uchg"):
                    pytest.skip("cannot mark an admin file undeletable")
                flagged.append(protected)
                raise OSError("injected clone failure")
            return real_clone(src, dst, **kwargs)

        cow.clone_tree_payload = contaminate
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "uchg-admin", base=base)
                try:
                    assert lease.path.name == "s-1"
                    _assert_plain_fallback(repo, lease, base, "clone-copy-failed")
                    admin = _gitdir_admin(lease.path)
                    assert admin.is_dir()
                    assert (admin / "gitdir").is_file()
                    assert (admin / "commondir").is_file()
                    assert pool._repo_clean_report(repo).clean
                    assert not any(
                        "discard" in path.name for path in lease.path.parent.iterdir()
                    )
                finally:
                    lease.release()
        finally:
            cow.clone_tree_payload = real_clone
            for path in flagged:
                _chflags(path, "nouchg")


def make_eol_repo(root: Path, text_dir: Path) -> tuple[Path, str, str, Path]:
    pin_host_git(root)
    repo = root / "repo"
    repo.mkdir()
    init_repo(repo)
    (repo / "included.txt").write_text("line\n", encoding="utf-8")
    (repo / text_dir).mkdir(exist_ok=True)
    (repo / text_dir / "included.txt").write_text("line\n", encoding="utf-8")
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    excluded.mkdir(parents=True)
    (excluded / "evidence.txt").write_text("heavy\n", encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "template without attributes")
    template = git(repo, "rev-parse", "HEAD")
    attributes = text_dir / ".gitattributes"
    (repo / attributes).write_text("*.txt text eol=crlf\n", encoding="utf-8")
    git(repo, "add", "--", str(attributes))
    git(repo, "commit", "-m", "crlf base")
    pattern = root / "seat-sparse.pattern"
    pattern.write_text(PATTERN_TEXT, encoding="utf-8")
    return repo.resolve(), template, git(repo, "rev-parse", "HEAD"), pattern


def make_conversion_attr_repo(root: Path, attributes: str) -> tuple[Path, str]:
    pin_host_git(root)
    repo = root / "repo"
    repo.mkdir()
    init_repo(repo)
    fixture = repo / "tests" / "fixtures" / "catalog-pins"
    fixture.mkdir(parents=True)
    (fixture / "pins.txt").write_text("pin\n", encoding="utf-8")
    (repo / ".gitattributes").write_text(attributes, encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "attribute fixture")
    return repo.resolve(), git(repo, "rev-parse", "HEAD")


def test_working_tree_encoding_attribute_is_blocked() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, commit = make_conversion_attr_repo(
            root, "*.txt working-tree-encoding=UTF-16LE\n"
        )
        with pytest.raises(cow.CowFallback, match="conversion:working-tree-encoding"):
            cow._checkout_attributes(repo, commit)


def test_eol_lf_preserves_crlf_blob_on_real_checkout() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo = root / "repo"
        repo.mkdir()
        pin_host_git(root)
        init_repo(repo)
        (repo / ".gitattributes").write_text("crlf.txt text eol=lf\n", encoding="utf-8")
        git(repo, "add", ".gitattributes")
        blob_bytes = b"first\r\nsecond\r\n"
        blob = subprocess.run(
            ["git", "hash-object", "-w", "--no-filters", "--stdin"],
            cwd=repo,
            input=blob_bytes,
            stdout=subprocess.PIPE,
            check=True,
        ).stdout.decode().strip()
        git(repo, "update-index", "--add", "--cacheinfo", f"100644,{blob},crlf.txt")
        git(repo, "commit", "-m", "commit CRLF blob")
        (repo / "crlf.txt").unlink(missing_ok=True)
        git(repo, "checkout", "--", "crlf.txt")
        assert (repo / "crlf.txt").read_bytes() == blob_bytes


def test_conversion_config_ignores_git_config_but_keeps_count_overrides() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, commit = make_conversion_attr_repo(root, "*.txt text eol=lf\n")
        previous = {
            key: os.environ.get(key)
            for key in (
                "GIT_CONFIG",
                "GIT_CONFIG_COUNT",
                "GIT_CONFIG_KEY_0",
                "GIT_CONFIG_VALUE_0",
            )
        }
        os.environ.update(
            {
                "GIT_CONFIG": "/dev/null",
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "core.autocrlf",
                "GIT_CONFIG_VALUE_0": "input",
            }
        )
        try:
            assert cow._checkout_context(repo, commit)["core.autocrlf"] == "input"
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def test_template_config_change_during_checkout_uses_plain_bytes() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text("*.txt text\n", encoding="utf-8")
        git(repo, "add", ".gitattributes")
        git(repo, "commit", "-m", "use core.eol for text")
        base = git(repo, "rev-parse", "HEAD")
        git(repo, "config", "core.eol", "lf")
        real_git = cow._git_ok
        real_materialize = cow._materialize_sparse_payload

        def change_before_checkout(cwd, *args, **kwargs):
            if args[-2:] == ("checkout-index", "--all"):
                git(repo, "config", "core.eol", "crlf")
            return real_git(cwd, *args, **kwargs)

        def restore_after_materialization(*args, **kwargs):
            try:
                return real_materialize(*args, **kwargs)
            finally:
                git(repo, "config", "core.eol", "lf")

        config = write_config(root, repo, pattern, cow=True)
        with isolated(root, config), pytest.MonkeyPatch.context() as patch:
            patch.setattr(cow, "_git_ok", change_before_checkout)
            patch.setattr(cow, "_materialize_sparse_payload", restore_after_materialization)
            with pool.acquire_worktree_seat(repo, "racy-template", base=base) as lease:
                _assert_plain_fallback(
                    repo, lease, base, "conversion:checkout-config-changed",
                )
                manual = root / "manual"
                plain_sparse_seat(repo, manual, "plain-racy-template", base, pattern)
                assert_same_seat(lease.path, manual, base)
                assert (lease.path / "included.txt").read_bytes() == b"keep me\n"


def test_seat_config_change_during_checkout_uses_plain_bytes() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text("*.txt text\n", encoding="utf-8")
        git(repo, "add", ".gitattributes")
        git(repo, "commit", "-m", "use core.eol for text")
        base = git(repo, "rev-parse", "HEAD")
        git(repo, "config", "core.eol", "lf")
        real_prime = cow.prime_sparse_worktree

        def change_after_prime(*args, **kwargs):
            result = real_prime(*args, **kwargs)
            git(repo, "config", "core.eol", "crlf")
            return result

        config = write_config(root, repo, pattern, cow=True)
        with isolated(root, config), pytest.MonkeyPatch.context() as patch:
            patch.setattr(cow, "prime_sparse_worktree", change_after_prime)
            with pool.acquire_worktree_seat(repo, "racy-seat", base=base) as lease:
                _assert_plain_fallback(
                    repo, lease, base, "conversion:checkout-config-changed",
                )
                manual = root / "manual"
                plain_sparse_seat(repo, manual, "plain-racy-seat", base, pattern)
                assert_same_seat(lease.path, manual, base)
                assert (lease.path / "included.txt").read_bytes() == b"keep me\r\n"


def test_context_mismatch_keeps_ready_generation() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        with pytest.MonkeyPatch.context() as patch:
            enable_generation_copy_on_non_apfs(patch, repo)
            with isolated(root, config):
                assert cow.prepare_for_new_seat(
                    repo, base_commit=base, pattern=PATTERN_TEXT
                ) is None
                digest = cow.profile_digest(PATTERN_TEXT)
                profile = cow.profile_dir(repo, digest)
                old_generation = (profile / "current").read_text(encoding="utf-8").strip()
                meta_path = profile / "gens" / old_generation / "meta.json"
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                meta.pop("checkout_config")
                broken_meta = json.dumps(meta).encode("utf-8")
                meta_path.write_bytes(broken_meta)

                reason = cow.prepare_for_new_seat(
                    repo, base_commit=base, pattern=PATTERN_TEXT
                )
                assert reason == "template-seed-context: conversion:template-config"
                assert cow.retryable_failure(reason) is True
                assert (
                    (profile / "current").read_text(encoding="utf-8").strip()
                    == old_generation
                )
                assert (profile / "gens" / old_generation).is_dir()
                assert meta_path.read_bytes() == broken_meta


def test_attribute_diff_error_fails_retryably_without_retiring_parent() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        with pytest.MonkeyPatch.context() as patch:
            enable_generation_copy_on_non_apfs(patch, repo)
            with isolated(root, config):
                assert cow.prepare_for_new_seat(
                    repo, base_commit=base, pattern=PATTERN_TEXT
                ) is None
                digest = cow.profile_digest(PATTERN_TEXT)
                profile = cow.profile_dir(repo, digest)
                parent_id = (profile / "current").read_text(encoding="utf-8").strip()
                parent_payload = cow.generation_payload(repo, digest, parent_id)

                (repo / ".gitattributes").write_text(
                    "*.txt text eol=crlf\n", encoding="utf-8"
                )
                git(repo, "add", "--", ".gitattributes")
                git(repo, "commit", "-m", "change root attributes")
                target = git(repo, "rev-parse", "HEAD")
                real_git_bytes = cow._git_bytes

                def fail_attribute_diff(cwd: Path, *args: str, **kwargs):
                    if args[:1] == ("diff",) and ".gitattributes" in args:
                        return subprocess.CompletedProcess(
                            args, 2, b"", b"injected attributes diff failure"
                        )
                    return real_git_bytes(cwd, *args, **kwargs)

                patch.setattr(cow, "_git_bytes", fail_attribute_diff)
                reason = cow.prepare_for_new_seat(
                    repo, base_commit=target, pattern=PATTERN_TEXT
                )
                assert reason == "conversion:check-attr"
                assert cow.retryable_failure(reason) is True
                assert (
                    (profile / "current").read_text(encoding="utf-8").strip()
                    == parent_id
                )
                assert parent_payload.is_dir()


def test_repo_wide_text_eol_cow_seat_matches_fresh_checkout() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text(
            "* text=auto eol=lf\n*.bin -text\ntracked.txt text eol=crlf\n",
            encoding="utf-8",
        )
        for index in range(32):
            (repo / f"payload-{index:02d}.bin").write_bytes(b"\0\r\n" + os.urandom(65533))
        git(repo, "add", "--", ".gitattributes", "*.bin")
        crlf = b"first\r\nsecond\r\n"
        blob = subprocess.run(
            ["git", "hash-object", "-w", "--no-filters", "--stdin"],
            cwd=repo, input=crlf, stdout=subprocess.PIPE, check=True,
        ).stdout.decode().strip()
        git(repo, "update-index", "--add", "--cacheinfo", f"100644,{blob},legacy.txt")
        git(repo, "commit", "-m", "add checkout attributes and a legacy CRLF blob")
        git(repo, "checkout", "--", "legacy.txt", "tracked.txt")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        with isolated(root, config):
            lease = pool.acquire_worktree_seat(repo, "text-lf-bytes", base=base)
            try:
                plain_sparse_seat(repo, manual, "plain-text-lf", base, pattern)
                assert_same_seat(lease.path, manual, base)
                assert git(lease.path, "status", "--porcelain") == ""
                assert (lease.path / "legacy.txt").read_bytes() == crlf
                assert (lease.path / "tracked.txt").read_bytes() == b"base\r\n"
                report = cow.read_seat_cow_report(lease.path)
                assert report is not None and report["population"] == "cow"
                meta = json.loads(
                    (
                        cow.profile_dir(repo, report["profile_digest"])
                        / "gens"
                        / report["generation"]
                        / "meta.json"
                    ).read_text(encoding="utf-8")
                )
                assert meta["core.autocrlf"] in (None, "false")
                assert meta["git_build"]
                assert meta["checkout_attributes"]
                plain_bytes = sum(
                    dedupe._private_bytes(manual / row[1])
                    for row in manifest(manual) if row[0] == "file"
                )
                cow_bytes = sum(
                    dedupe._private_bytes(lease.path / row[1])
                    for row in manifest(lease.path) if row[0] == "file"
                )
                print(f"TEXT_EOL_SEAT_PRIVATE_BYTES plain={plain_bytes} cow={cow_bytes}")
                assert plain_bytes >= 2 * 1024 * 1024
                assert cow_bytes < plain_bytes * 0.65
            finally:
                lease.release()


def test_template_git_mismatch_falls_back_to_fresh_checkout() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        with isolated(root, write_config(root, repo, pattern, cow=True)):
            assert cow.prepare_for_new_seat(repo, base_commit=base, pattern=PATTERN_TEXT) is None
            profile = cow.profile_dir(repo, cow.profile_digest(PATTERN_TEXT))
            generation = (profile / "current").read_text().strip()
            meta_path = profile / "gens" / generation / "meta.json"
            meta = json.loads(meta_path.read_text())
            meta["git_build"] = "different Git build"
            meta_path.write_text(json.dumps(meta))
            lease = pool.acquire_worktree_seat(repo, "git-build-mismatch", base=base)
            try:
                _assert_plain_fallback(repo, lease, base, "conversion:template-git")
                manual = root / "manual"
                plain_sparse_seat(repo, manual, "manual-git-build-mismatch", base, pattern)
                assert_same_seat(lease.path, manual, base)
            finally:
                lease.release()


def test_cow_repairs_changed_payload_path() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        with isolated(root, write_config(root, repo, pattern, cow=True)):
            assert cow.prepare_for_new_seat(repo, base_commit=base, pattern=PATTERN_TEXT) is None
            digest = cow.profile_digest(PATTERN_TEXT)
            generation = (cow.profile_dir(repo, digest) / "current").read_text().strip()
            template = cow.generation_payload(repo, digest, generation)
            (template / "tracked.txt").write_text("changed clone source\n")
            lease = pool.acquire_worktree_seat(repo, "repair-payload", base=base)
            try:
                report = cow.read_seat_cow_report(lease.path)
                assert report is not None and report["population"] == "cow"
                assert git(lease.path, "status", "--porcelain") == ""
                assert (lease.path / "tracked.txt").read_bytes() == b"base\n"
                unchanged = cow._clone_id(template / "included.txt")
                assert unchanged is not None
                assert cow._clone_id(lease.path / "included.txt") == unchanged
            finally:
                lease.release()


def test_attributes_change_matches_plain_seat_bytes() -> None:
    for text_dir in (Path("."), Path("nested")):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            require_clonefile(root)
            repo, template, base, pattern = make_eol_repo(root, text_dir)
            path = text_dir / "included.txt"
            assert git(repo, "rev-parse", f"{template}:{path}") == git(
                repo, "rev-parse", f"{base}:{path}"
            )
            config = write_config(root, repo, pattern, cow=True, seats=2)
            manual = root / "manual"
            with isolated(root, config):
                with pool.acquire_worktree_seat(repo, "eol-template", base=template) as first:
                    assert (first.path / path).read_bytes() == b"line\n"
                    # The reset must still rewrite bytes after Git has warmed the index.
                    assert git(first.path, "status", "--porcelain") == ""
                    plain_sparse_seat(repo, manual, "manual-eol", base, pattern)
                    with pool.acquire_worktree_seat(repo, "eol-base", base=base) as new:
                        assert new.created
                        finish_seat_holder(first)
                        with pool.acquire_worktree_seat(repo, "eol-reuse", base=base) as reused:
                            assert reused.path == first.path
                            for seat in (new, reused):
                                assert_same_seat(seat.path, manual, base)
                                assert (seat.path / path).read_bytes() == b"line\r\n"
                                report = cow.read_seat_cow_report(seat.path)
                                assert report is not None
                                if seat is reused:
                                    assert report["population"] == "plain"
                                    assert report["reason"] == "conversion:template-attributes"
                                else:
                                    assert report["population"] == "cow"
                                    assert report["reason"] is None


def test_nested_attribute_changes_seed_and_match_fresh_checkout() -> None:
    cases = (
        (
            "*.txt whitespace=-blank-at-eol\n",
            b"nested\n",
            "plain-nested-attributes",
        ),
        ("*.txt text eol=crlf\n", b"nested\r\n", "plain-nested-eol"),
    )
    for attribute_text, expected_bytes, branch in cases:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo, template, pattern = make_nested_attribute_repo(root)
            config = write_config(root, repo, pattern, cow=True)
            fresh = root / "fresh"
            with pytest.MonkeyPatch.context() as patch:
                clone_supported = enable_generation_copy_on_non_apfs(patch, repo)
                with isolated(root, config):
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=template, pattern=PATTERN_TEXT
                    ) is None
                    digest = cow.profile_digest(PATTERN_TEXT)
                    profile = cow.profile_dir(repo, digest)
                    parent_id = (profile / "current").read_text().strip()
                    parent_payload = cow.generation_payload(repo, digest, parent_id)
                    parent_file_clone_id = cow._clone_id(
                        parent_payload / "included.txt"
                    )

                    attributes = repo / "nested" / ".gitattributes"
                    attributes.write_text(attribute_text, encoding="utf-8")
                    git(repo, "add", "--", "nested/.gitattributes")
                    git(repo, "commit", "-m", "change nested attributes")
                    base = git(repo, "rev-parse", "HEAD")
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=base, pattern=PATTERN_TEXT
                    ) is None

                    generation_id = (profile / "current").read_text().strip()
                    assert generation_id != parent_id
                    generation = cow.generation_payload(
                        repo, digest, generation_id
                    )
                    meta = json.loads(
                        (profile / "gens" / generation_id / "meta.json").read_text()
                    )
                    assert meta["seed_source"] == {
                        "generation_id": parent_id,
                        "commit": template,
                    }
                    assert (
                        (generation / "nested" / "payload.txt").read_bytes()
                        == expected_bytes
                    )
                    plain_sparse_seat(repo, fresh, branch, base, pattern)
                    assert manifest(generation) == manifest(fresh)
                    if clone_supported:
                        assert parent_file_clone_id is not None
                        assert (
                            cow._clone_id(generation / "included.txt")
                            == parent_file_clone_id
                        )


def test_root_attribute_changes_seed_and_match_fresh_checkout() -> None:
    cases = (
        ("*.txt text eol=crlf\n", b"keep me\r\n", True),
        ("*.txt whitespace=-blank-at-eol\n", b"keep me\n", False),
    )
    for attributes_text, expected_bytes, rewrites in cases:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo, template, pattern = make_sparse_repo(root)
            (repo / "included.bin").write_bytes(b"\0unchanged\n")
            git(repo, "add", "--", "included.bin")
            git(repo, "commit", "-m", "add unchanged binary")
            template = git(repo, "rev-parse", "HEAD")
            config = write_config(root, repo, pattern, cow=True)
            fresh = root / "fresh"
            with pytest.MonkeyPatch.context() as patch:
                clone_supported = enable_generation_copy_on_non_apfs(patch, repo)
                patch.setattr(
                    pool,
                    "_remint_cow_flag_path",
                    lambda: root / "no-remint-cow.flag",
                )
                with isolated(root, config):
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=template, pattern=PATTERN_TEXT
                    ) is None
                    digest = cow.profile_digest(PATTERN_TEXT)
                    profile = cow.profile_dir(repo, digest)
                    parent_id = (profile / "current").read_text().strip()
                    parent_payload = cow.generation_payload(repo, digest, parent_id)
                    parent_binary_clone_id = cow._clone_id(
                        parent_payload / "included.bin"
                    )
                    parent_text_clone_id = cow._clone_id(
                        parent_payload / "included.txt"
                    )

                    (repo / ".gitattributes").write_text(attributes_text, encoding="utf-8")
                    git(repo, "add", "--", ".gitattributes")
                    git(repo, "commit", "-m", "change root attributes")
                    base = git(repo, "rev-parse", "HEAD")
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=base, pattern=PATTERN_TEXT
                    ) is None

                    generation_id = (profile / "current").read_text().strip()
                    generation = cow.generation_payload(repo, digest, generation_id)
                    meta = json.loads(
                        (profile / "gens" / generation_id / "meta.json").read_text()
                    )
                    assert meta["seed_source"] == {
                        "generation_id": parent_id,
                        "commit": template,
                    }
                    assert (generation / "included.txt").read_bytes() == expected_bytes
                    plain_sparse_seat(
                        repo, fresh, f"plain-root-{generation_id}", base, pattern
                    )
                    assert manifest(generation) == manifest(fresh)
                    if clone_supported:
                        assert parent_binary_clone_id is not None
                        assert (
                            cow._clone_id(generation / "included.bin")
                            == parent_binary_clone_id
                        )
                        if not rewrites:
                            assert parent_text_clone_id is not None
                            assert (
                                cow._clone_id(generation / "included.txt")
                                == parent_text_clone_id
                            )


def test_parent_attribute_macros_rewrite_effective_paths() -> None:
    cases = (
        (
            "*.txt text eol=crlf\n",
            "[attr]diff -text\n*.txt diff\n",
            b"keep me\r\n",
            b"keep me\n",
        ),
        (
            "*.txt text eol=lf\n",
            "[attr]whitespace eol=crlf\n*.txt whitespace\n",
            b"keep me\n",
            b"keep me\r\n",
        ),
    )
    for source_attributes, target_attributes, parent_bytes, target_bytes in cases:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo, _base, pattern = make_sparse_repo(root)
            (repo / ".gitattributes").write_text(source_attributes, encoding="utf-8")
            (repo / "included.txt").write_bytes(b"keep me\r\n")
            git(repo, "add", "--", ".gitattributes", "included.txt")
            git(repo, "commit", "-m", "add parent attribute macro")
            template = git(repo, "rev-parse", "HEAD")
            config = write_config(root, repo, pattern, cow=True)
            fresh = root / "fresh"
            with pytest.MonkeyPatch.context() as patch:
                enable_generation_copy_on_non_apfs(patch, repo)
                patch.setattr(
                    pool,
                    "_remint_cow_flag_path",
                    lambda: root / "no-remint-cow.flag",
                )
                with isolated(root, config):
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=template, pattern=PATTERN_TEXT
                    ) is None
                    digest = cow.profile_digest(PATTERN_TEXT)
                    profile = cow.profile_dir(repo, digest)
                    parent_id = (profile / "current").read_text().strip()
                    parent_payload = cow.generation_payload(repo, digest, parent_id)
                    assert (parent_payload / "included.txt").read_bytes() == parent_bytes

                    (repo / ".gitattributes").write_text(target_attributes, encoding="utf-8")
                    git(repo, "add", "--", ".gitattributes")
                    git(repo, "commit", "-m", "use parent attribute macro")
                    base = git(repo, "rev-parse", "HEAD")
                    assert cow.prepare_for_new_seat(
                        repo, base_commit=base, pattern=PATTERN_TEXT
                    ) is None

                    generation_id = (profile / "current").read_text().strip()
                    generation = cow.generation_payload(repo, digest, generation_id)
                    meta = json.loads(
                        (profile / "gens" / generation_id / "meta.json").read_text()
                    )
                    assert meta["seed_source"] == {
                        "generation_id": parent_id,
                        "commit": template,
                    }
                    assert (generation / "included.txt").read_bytes() == target_bytes
                    plain_sparse_seat(
                        repo, fresh, f"plain-macro-{generation_id}", base, pattern
                    )
                    assert manifest(generation) == manifest(fresh)


def test_dirty_remint_clone_repairs_from_index_and_stays_seeded() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        remint_flag = root / "remint-cow.flag"
        with pytest.MonkeyPatch.context() as patch:
            enable_generation_copy_on_non_apfs(patch, repo)
            patch.setattr(pool, "_remint_cow_flag_path", lambda: remint_flag)
            with isolated(root, config):
                assert cow.prepare_for_new_seat(
                    repo, base_commit=base, pattern=PATTERN_TEXT
                ) is None
                digest = cow.profile_digest(PATTERN_TEXT)
                profile = cow.profile_dir(repo, digest)
                parent_id = (profile / "current").read_text().strip()
                remint_flag.touch()
                clone = cow.clone_tree_payload

                def dirty_clone(source, destination, **kwargs):
                    result = clone(source, destination, **kwargs)
                    (destination / "included.txt").write_bytes(b"dirty clone\n")
                    return result

                patch.setattr(cow, "clone_tree_payload", dirty_clone)
                assert cow.prepare_for_new_seat(
                    repo,
                    base_commit=base,
                    pattern=PATTERN_TEXT,
                    force_refresh=True,
                ) is None
                generation_id = (profile / "current").read_text().strip()
                generation = cow.generation_payload(repo, digest, generation_id)
                meta = json.loads(
                    (profile / "gens" / generation_id / "meta.json").read_text()
                )
                assert meta["seed_source"] == {
                    "generation_id": parent_id,
                    "commit": base,
                }
                assert (generation / "included.txt").read_bytes() == b"keep me\n"


def test_generation_lookup_failure_falls_back() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, template, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        calls = {"n": 0}
        real = cow._git_bytes

        def flaky(cwd, *args, **kwargs):
            if args[:2] == ("sparse-checkout", "check-rules"):
                calls["n"] += 1
                if calls["n"] == 2:
                    raise OSError("git sparse-checkout check-rules failed: injected")
            return real(cwd, *args, **kwargs)

        cow._git_bytes = flaky
        leases = _Leases()
        try:
            with isolated(root, config):
                try:
                    leases.add(
                        pool.acquire_worktree_seat(repo, "lookup-origin", base=template)
                    )
                    git(repo, "commit", "--allow-empty", "-m", "ahead")
                    ahead = git(repo, "rev-parse", "HEAD")
                    seat = leases.add(
                        pool.acquire_worktree_seat(repo, "lookup-ahead", base=ahead)
                    )
                    report = cow.read_seat_cow_report(seat.path)
                    assert report is not None
                    assert report["population"] == "plain"
                    assert str(report["reason"]).startswith("git-error")
                    assert git(seat.path, "rev-parse", "HEAD") == ahead
                    assert git(seat.path, "status", "--porcelain") == ""
                    assert not (seat.path / EXCLUDED).exists()
                    assert calls["n"] == 2
                finally:
                    leases.release()
        finally:
            cow._git_bytes = real


def test_check_rules_stalled_child_is_bounded_retryable(tmp_path: Path) -> None:
    """A child that never drains stdin still yields a bounded retryable failure.

    This verifies the file-backed input and deadline behavior. It does not
    emulate or prove the precise Darwin pipe-readiness mechanism from the fleet
    incident.
    """
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    marker = tmp_path / "check-rules-stdin"
    fake_git = fake_bin / "git"
    fake_git.write_text(
        f"#!{sys.executable}\n"
        "import os, stat, sys, time\n"
        "args = sys.argv[1:]\n"
        "if 'ls-tree' in args:\n"
        "    out = sys.stdout.buffer\n"
        "    for index in range(512):\n"
        "        path = f'file-{index:04d}-' + ('x' * 80) + '.txt'\n"
        "        out.write(b'100644 blob ' + (b'1' * 40) + b' 1\\t' + path.encode() + b'\\0')\n"
        "    raise SystemExit(0)\n"
        "if 'sparse-checkout' in args and 'check-rules' in args:\n"
        "    regular = stat.S_ISREG(os.fstat(0).st_mode)\n"
        f"    with open({str(marker)!r}, 'w') as stream:\n"
            "        mode = stat.S_IMODE(os.fstat(0).st_mode)\n"
            "        stream.write(f'{os.getpid()} {regular} {mode:o}')\n"
        "    if not regular:\n"
        "        os.read(0, 1)\n"
        "    time.sleep(30)\n"
        "    raise SystemExit(0)\n"
        "raise SystemExit(f'unexpected git args: {args!r}')\n",
        encoding="utf-8",
    )
    fake_git.chmod(0o755)
    env = os.environ.copy()
    env["PATH"] = str(fake_bin) + os.pathsep + env.get("PATH", "")

    worker = """
import json, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import goalflight_seat_cow as cow
try:
    cow._tree_diff_bytes(
        Path(sys.argv[2]), "1" * 40, "2" * 40, "/*\\n",
        deadline=time.monotonic() + 4.0,
    )
except OSError as exc:
    reason = str(exc)
    print(json.dumps({"reason": reason, "retryable": cow.retryable_failure(reason)}))
else:
    raise SystemExit("expected the stalled check-rules child to time out")
"""
    child = subprocess.Popen(
        [sys.executable, "-c", worker, str(ROOT / "scripts"), str(repo)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    started = time.monotonic()
    try:
        stdout, stderr = child.communicate(timeout=8)
    except subprocess.TimeoutExpired:
        if marker.exists():
            try:
                os.kill(int(marker.read_text(encoding="utf-8").split()[0]), signal.SIGKILL)
            except (OSError, ValueError, IndexError):
                pass
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=2)
        pytest.fail("stalled check-rules stdin blocked past the population deadline")

    elapsed = time.monotonic() - started
    assert child.returncode == 0, stderr
    assert elapsed < 7.5
    report = json.loads(stdout)
    assert marker.exists(), {"report": report, "stderr": stderr}
    stdin_record = marker.read_text(encoding="utf-8")
    assert stdin_record.split()[1:] == ["True", "600"], stdin_record
    assert report["retryable"] is True
    assert "timed out" in report["reason"].lower()


def test_concurrent_build_does_not_tear_a_clone() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, template, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        with isolated(root, config):
            assert cow.prepare_for_new_seat(repo, base_commit=template, pattern=PATTERN_TEXT) is None
            generation = cow.open_usable_generation(
                repo, base_commit=template, pattern=PATTERN_TEXT
            )
            assert generation is not None
            snapshot = manifest(generation.payload)
            (repo / "tracked.txt").write_text("tracked\n" * 1024, encoding="utf-8")
            (repo / "included.txt").write_text("included\n" * 1024, encoding="utf-8")
            (repo / EXCLUDED).write_text("excluded\n" * 1024, encoding="utf-8")
            git(repo, "add", "--", ".")
            git(repo, "commit", "-m", "far ahead tree")
            ahead = git(repo, "rev-parse", "HEAD")
            errors: list[BaseException] = []

            def refresh() -> None:
                try:
                    reason = cow.prepare_for_new_seat(
                        repo, base_commit=ahead, pattern=PATTERN_TEXT
                    )
                    if reason:
                        raise AssertionError(reason)
                except BaseException as exc:
                    errors.append(exc)

            worker = threading.Thread(target=refresh)
            worker.start()
            worker.join()
            assert errors == []
            assert generation.payload.is_dir()
            held_lock = cow.generation_lock_path(
                repo, generation.digest, generation.gen_id
            )
            assert held_lock.is_file()
            destination = root / "clone"
            destination.mkdir()
            kind = cow.clone_tree_payload(generation.payload, destination)
            assert kind == "clonefile"
            assert manifest(destination) == snapshot
            old_payload = generation.payload
            generation.release()
            assert cow.prepare_for_new_seat(repo, base_commit=ahead, pattern=PATTERN_TEXT) is None
            assert not old_payload.exists()
            assert not held_lock.exists()


def test_refresh_failure_repairs_in_place() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        real = pool._git_proc

        def fail_refresh(cwd, *args, **kwargs):
            if "update-index" in args:
                return subprocess.CompletedProcess(
                    args=["git", *args],
                    returncode=2,
                    stdout="",
                    stderr="injected refresh failure",
                )
            return real(cwd, *args, **kwargs)

        pool._git_proc = fail_refresh
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "refresh-fail", base=base)
                try:
                    assert lease.path.name == "s-1"
                    _assert_plain_fallback(repo, lease, base, "git-error")
                    manual = root / "manual"
                    plain_sparse_seat(repo, manual, "manual-refresh", base, pattern)
                    assert_same_seat(lease.path, manual, base)
                    assert pool._repo_clean_report(repo).clean
                finally:
                    lease.release()
        finally:
            pool._git_proc = real


def test_failing_post_checkout_hook_runs_once() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n"
            + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n"
            + "exit 1\n",
        )
        config = write_config(root, repo, pattern, cow=True, seats=4)
        with isolated(root, config):
            with pytest.raises(pool.WorktreeSeatUnavailable) as caught:
                pool.acquire_worktree_seat(repo, "hook-fail", base=base)
            stuck = repo / "worktrees" / "s-1"
            assert stuck.is_dir()
            assert (stuck / ".git").is_file()
            assert hook_count(log, stuck) == 1
            assert any(
                name == "s-1" and "operator must inspect" in reason
                for name, reason in caught.value.skipped_slots
            )
            text = str(caught.value)
            assert "seat_preparation_failed" not in text
            assert "repo_not_clean" not in text
            assert pool._repo_clean_report(repo).clean
            assert not any("discard" in path.name for path in stuck.parent.iterdir())


def test_verification_failure_falls_back_to_full_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        log = install_hook(
            root,
            repo,
            "#!/bin/sh\n" + f"printf '%s\\n' \"$PWD\" >> {shlex.quote(str(root / 'hook.log'))}\n",
        )
        config = write_config(root, repo, pattern, cow=True, seats=4)
        real = pool._git
        state = {"status": 0, "checkout": 0}

        def fail_first_status(cwd, *args, **kwargs):
            if (
                len(args) >= 3
                and args[0] == "-c"
                and args[2] == "checkout"
                and "worktrees" in str(cwd)
            ):
                state["checkout"] += 1
            if args == ("status", "--porcelain") and "worktrees" in str(cwd):
                state["status"] += 1
                if state["status"] == 1:
                    raise pool.WorktreeSeatError("injected verification failure")
            return real(cwd, *args, **kwargs)

        pool._git = fail_first_status
        try:
            with isolated(root, config):
                lease = pool.acquire_worktree_seat(repo, "verify-fail", base=base)
                try:
                    assert git(lease.path, "rev-parse", "HEAD") == base
                    assert not git(lease.path, "status", "--porcelain")
                    assert "S " not in git(lease.path, "ls-files", "-t")
                    assert (
                        lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt"
                    ).is_file()
                    report = cow.read_seat_cow_report(lease.path)
                    assert report is not None and report["population"] == "plain"
                    assert state["checkout"] == 2
                    assert hook_count(log, lease.path) == 2
                finally:
                    lease.release()
                assert pool._repo_clean_report(repo).clean
        finally:
            pool._git = real


def test_persistent_checkout_failure_skips_without_removing_the_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True, seats=4)
        real = pool._git

        def always_fail(cwd, *args, **kwargs):
            if (
                len(args) >= 3
                and args[0] == "-c"
                and args[2] == "checkout"
                and "worktrees" in str(cwd)
            ):
                raise pool.WorktreeSeatError("injected checkout failure")
            return real(cwd, *args, **kwargs)

        pool._git = always_fail
        try:
            with isolated(root, config):
                with pytest.raises(pool.WorktreeSeatUnavailable) as caught:
                    pool.acquire_worktree_seat(repo, "checkout-stuck", base=base)
                stuck = repo / "worktrees" / "s-1"
                assert stuck.is_dir()
                assert (stuck / ".git").is_file()
                admin = _gitdir_admin(stuck)
                assert (admin / "gitdir").is_file()
                text = str(caught.value)
                assert "seat_preparation_failed" not in text
                assert "repo_not_clean" not in text
                assert any(
                    "operator must inspect" in reason
                    for _name, reason in caught.value.skipped_slots
                )
                assert pool._repo_clean_report(repo).clean
                assert not any("discard" in path.name for path in stuck.parent.iterdir())
        finally:
            pool._git = real


def test_info_attributes_filter_uses_plain() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        common = Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
        info = common / "info"
        info.mkdir(parents=True, exist_ok=True)
        (info / "attributes").write_text("*.txt filter=mark\n", encoding="utf-8")
        git(repo, "config", "filter.mark.smudge", "sed 's/^/MARK:/'")
        git(repo, "config", "filter.mark.clean", "sed 's/^MARK://'")
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "info-filter", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-info", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes().startswith(b"MARK:")
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("conversion:filter")
            finally:
                leases.release()


def test_filter_named_unspecified_uses_plain() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text("*.txt filter=unspecified\n", encoding="utf-8")
        git(repo, "add", "--", ".gitattributes")
        git(repo, "commit", "-m", "driver named unspecified")
        base = git(repo, "rev-parse", "HEAD")
        git(repo, "config", "filter.unspecified.smudge", "sed 's/^/SMUDGE:/'")
        git(repo, "config", "filter.unspecified.clean", "sed 's/^SMUDGE://'")
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "filter-unspecified", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-unspecified", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes().startswith(b"SMUDGE:")
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("conversion:filter")
            finally:
                leases.release()


def test_global_attributes_eol_uses_cow() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        xdg = root / "xdg"
        (xdg / "git").mkdir(parents=True)
        (xdg / "git" / "attributes").write_text("*.txt eol=crlf\n", encoding="utf-8")
        prior = os.environ.get("XDG_CONFIG_HOME")
        os.environ["XDG_CONFIG_HOME"] = str(xdg)
        manual = root / "manual"
        leases = _Leases()
        try:
            with isolated(root, config):
                try:
                    seat = leases.add(
                        pool.acquire_worktree_seat(repo, "global-eol", base=base)
                    )
                    plain_sparse_seat(repo, manual, "manual-global", base, pattern)
                    assert_same_seat(seat.path, manual, base)
                    assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                    report = cow.read_seat_cow_report(seat.path)
                    assert report is not None
                    assert report["population"] == "cow"
                finally:
                    leases.release()
        finally:
            if prior is None:
                os.environ.pop("XDG_CONFIG_HOME", None)
            else:
                os.environ["XDG_CONFIG_HOME"] = prior


def test_autocrlf_uses_plain_checkout_for_new_and_reused_seats() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True, seats=2)
        manual = root / "manual"
        with isolated(root, config):
            with pool.acquire_worktree_seat(repo, "before-autocrlf", base=base) as first:
                assert (first.path / "included.txt").read_bytes() == b"keep me\n"
                git(repo, "config", "core.autocrlf", "true")
                assert git(first.path, "status", "--porcelain") == ""
                plain_sparse_seat(repo, manual, "manual-autocrlf", base, pattern)
                with pool.acquire_worktree_seat(repo, "autocrlf", base=base) as new:
                    assert new.created
                    finish_seat_holder(first)
                    with pool.acquire_worktree_seat(repo, "reuse-autocrlf", base=base) as reused:
                        assert reused.path == first.path
                        for seat in (new, reused):
                            assert_same_seat(seat.path, manual, base)
                            assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                            report = cow.read_seat_cow_report(seat.path)
                            assert report is not None
                            assert report["population"] == "plain"
                            assert report["reason"] == "conversion:autocrlf"


def test_attr_tree_uses_plain() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text("*.txt eol=crlf\n", encoding="utf-8")
        git(repo, "add", "--", ".gitattributes")
        git(repo, "commit", "-m", "attr tree")
        attr = git(repo, "rev-parse", "HEAD")
        git(repo, "rm", "-f", "--", ".gitattributes")
        git(repo, "commit", "-m", "base without attributes")
        base = git(repo, "rev-parse", "HEAD")
        git(repo, "config", "attr.tree", attr)
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "attr-tree", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-attr-tree", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("conversion:attr-tree")
            finally:
                leases.release()


def test_quoted_attribute_uses_cow() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text(
            '* note=" text eol=crlf\n', encoding="utf-8"
        )
        git(repo, "add", "--", ".gitattributes")
        git(repo, "commit", "-m", "quoted attributes")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "quoted-attr", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-quoted", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "cow"
            finally:
                leases.release()


def test_bare_cr_attribute_separator_uses_cow() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_bytes(b"*.txt\reol=crlf\n")
        git(repo, "add", "--", ".gitattributes")
        git(repo, "commit", "-m", "bare cr separator")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "bare-cr", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-cr", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "cow"
            finally:
                leases.release()


def test_attributes_file_trailing_space_uses_cow() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        real = root / "attributes "
        real.write_text("*.txt eol=crlf\n", encoding="utf-8")
        (root / "attributes").write_text("# no conversion\n", encoding="utf-8")
        git(repo, "config", "core.attributesFile", str(real))
        shown = subprocess.run(
            ["git", "config", "--get", "core.attributesFile"],
            cwd=str(repo),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        assert shown.stdout == str(real).encode() + b"\n"
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "attr-space", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-space", base, pattern)
                assert_same_seat(seat.path, manual, base)
                assert (seat.path / "included.txt").read_bytes() == b"keep me\r\n"
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "cow"
            finally:
                leases.release()


def test_includeif_symlinks_false_uses_plain() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, _base, pattern = make_sparse_repo(root)
        (repo / "link").symlink_to("included.txt")
        git(repo, "add", "--", "link")
        git(repo, "commit", "-m", "symlink")
        base = git(repo, "rev-parse", "HEAD")
        extra = root / "seat-symlinks.gitconfig"
        extra.write_text("[core]\n\tsymlinks = false\n", encoding="utf-8")
        common = git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")
        git(repo, "config", f"includeIf.gitdir:{common}/worktrees/.path", str(extra))
        config = write_config(root, repo, pattern, cow=True)
        manual = root / "manual"
        leases = _Leases()
        with isolated(root, config):
            try:
                seat = leases.add(
                    pool.acquire_worktree_seat(repo, "includeif-symlinks", base=base)
                )
                plain_sparse_seat(repo, manual, "manual-symlinks", base, pattern)
                assert_same_seat(seat.path, manual, base)
                link = seat.path / "link"
                assert link.is_file() and not link.is_symlink()
                assert link.read_bytes() == b"included.txt"
                report = cow.read_seat_cow_report(seat.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("conversion:symlinks")
                digest = hashlib.sha256(PATTERN_TEXT.encode("utf-8")).hexdigest()
                gen_id = (cow.profile_dir(repo, digest) / "current").read_text(
                    encoding="utf-8"
                ).strip()
                template_link = cow.generation_payload(repo, digest, gen_id) / "link"
                assert template_link.is_symlink()
                assert os.readlink(template_link) == "included.txt"
            finally:
                leases.release()


def test_smudge_filter_config_uses_plain() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        (repo / ".gitattributes").write_text("*.txt filter=mark\n", encoding="utf-8")
        git(repo, "add", "--", ".gitattributes")
        git(repo, "commit", "-m", "mark filter attribute")
        base = git(repo, "rev-parse", "HEAD")
        config = write_config(root, repo, pattern, cow=True)
        leases = _Leases()
        with isolated(root, config):
            try:
                origin = leases.add(
                    pool.acquire_worktree_seat(repo, "smudge-origin", base=base)
                )
                origin_report = cow.read_seat_cow_report(origin.path)
                assert origin_report is not None
                assert origin_report["population"] == "plain"
                assert str(origin_report["reason"]).startswith("conversion:filter")
                manual_raw = root / "manual-raw"
                plain_sparse_seat(repo, manual_raw, "manual-smudge-raw", base, pattern)
                assert_same_seat(origin.path, manual_raw, base)
                git(repo, "config", "filter.mark.smudge", "sed 's/^/OLD:/'")
                git(repo, "config", "filter.mark.clean", "sed 's/^OLD://'")
                changed = leases.add(
                    pool.acquire_worktree_seat(repo, "smudge-old", base=base)
                )
                manual = root / "manual-old"
                plain_sparse_seat(repo, manual, "manual-smudge-old", base, pattern)
                assert_same_seat(changed.path, manual, base)
                assert (changed.path / "included.txt").read_bytes().startswith(b"OLD:")
                report = cow.read_seat_cow_report(changed.path)
                assert report is not None
                assert report["population"] == "plain"
                assert str(report["reason"]).startswith("conversion:filter")
                git(repo, "config", "filter.mark.smudge", "sed 's/^/NEW:/'")
                git(repo, "config", "filter.mark.clean", "sed 's/^NEW://'")
                renamed = leases.add(
                    pool.acquire_worktree_seat(repo, "smudge-new", base=base)
                )
                manual_new = root / "manual-new"
                plain_sparse_seat(repo, manual_new, "manual-smudge-new", base, pattern)
                assert_same_seat(renamed.path, manual_new, base)
                assert (renamed.path / "included.txt").read_bytes().startswith(b"NEW:")
                later = cow.read_seat_cow_report(renamed.path)
                assert later is not None
                assert later["population"] == "plain"
                assert str(later["reason"]).startswith("conversion:filter")
            finally:
                leases.release()


def test_missing_reader_lock_is_not_recreated() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        repo, base, pattern = make_sparse_repo(root)
        config = write_config(root, repo, pattern, cow=True)
        with isolated(root, config):
            assert (
                cow.prepare_for_new_seat(repo, base_commit=base, pattern=PATTERN_TEXT)
                is None
            )
            generation = cow.open_usable_generation(
                repo, base_commit=base, pattern=PATTERN_TEXT
            )
            assert generation is not None
            lock = cow.generation_lock_path(repo, generation.digest, generation.gen_id)
            assert lock.is_file()
            old_payload = generation.payload
            generation.release()
            os.unlink(lock)
            parent = lock.parent
            again = cow.open_usable_generation(
                repo, base_commit=base, pattern=PATTERN_TEXT
            )
            assert again is None
            assert not lock.exists()
            assert old_payload.is_dir()
            cow._rm_real_dir(parent)
            absent = cow.open_usable_generation(
                repo, base_commit=base, pattern=PATTERN_TEXT
            )
            assert absent is None
            assert not parent.exists()
            assert (
                cow.prepare_for_new_seat(repo, base_commit=base, pattern=PATTERN_TEXT)
                is None
            )
            assert not old_payload.exists()
            rebuilt = cow.open_usable_generation(
                repo, base_commit=base, pattern=PATTERN_TEXT
            )
            assert rebuilt is not None
            assert rebuilt.gen_id != generation.gen_id
            assert cow.generation_lock_path(
                repo, rebuilt.digest, rebuilt.gen_id
            ).is_file()
            rebuilt.release()


def test_measured_write_bytes_for_three_thousand_file_seat() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        require_clonefile(root)
        pin_host_git(root)
        plain_repo = root / "plain-repo"
        plain_repo.mkdir()
        init_repo(plain_repo)
        files = plain_repo / "payload"
        files.mkdir()
        for index in range(3_000):
            (files / f"file-{index:04d}.bin").write_bytes(os.urandom(4096))
        git(plain_repo, "add", "--", "payload")
        git(plain_repo, "commit", "-m", "large seat fixture")
        base = git(plain_repo, "rev-parse", "HEAD")
        cow_repo = root / "cow-repo"
        git(root, "clone", "--shared", str(plain_repo), str(cow_repo))
        git(cow_repo, "config", "extensions.worktreeConfig", "true")
        pattern = "/*\n"
        config = root / "capacity.local.json"
        config.write_text(
            json.dumps({
                "worktrees_per_repo": 2,
                "seat_cow_templates": {str(plain_repo): False},
            }),
            encoding="utf-8",
        )

        def private_payload_bytes(tree: Path) -> int:
            total = 0
            for current, dirs, names in os.walk(tree):
                dirs[:] = [name for name in dirs if name != ".git"]
                for name in names:
                    path = Path(current) / name
                    if path.name != ".git" and path.is_file() and not path.is_symlink():
                        total += dedupe._private_bytes(path)
            return total

        with isolated(root, config):
            plain_bytes = 0
            cold_template_bytes = 0
            first_seat_private_bytes = 0
            warm_seat_private_bytes = 0
            plain_lease = None
            cow_lease = None
            warm_lease = None
            try:
                plain_lease = pool.acquire_worktree_seat(
                    plain_repo, "write-measure-plain", base=base
                )
                plain_bytes = private_payload_bytes(plain_lease.path)
                plain_lease.release()
                git(plain_repo, "worktree", "remove", "--force", str(plain_lease.path))
                plain_lease = None

                config.write_text(
                    json.dumps({
                        "worktrees_per_repo": 2,
                        "seat_cow_templates": {str(cow_repo): True},
                    }),
                    encoding="utf-8",
                )
                assert cow.prepare_for_new_seat(
                    cow_repo, base_commit=base, pattern=pattern
                ) is None
                digest = cow.profile_digest(pattern)
                generation_id = (
                    cow.profile_dir(cow_repo, digest) / "current"
                ).read_text(encoding="utf-8").strip()
                template = cow.generation_payload(cow_repo, digest, generation_id)
                cold_template_bytes = private_payload_bytes(template)
                cow_lease = pool.acquire_worktree_seat(
                    cow_repo, "write-measure-cow", base=base
                )
                report = cow.read_seat_cow_report(cow_lease.path)
                assert report is not None
                assert report["population"] == "cow"
                assert report["operation"] == "new"
                assert report["generation"] == generation_id
                first_seat_private_bytes = private_payload_bytes(cow_lease.path)
                warm_lease = pool.acquire_worktree_seat(
                    cow_repo, "write-measure-warm", base=base
                )
                warm_seat_private_bytes = private_payload_bytes(warm_lease.path)
                cumulative_payload_allocation = (
                    cold_template_bytes
                    + first_seat_private_bytes
                    + warm_seat_private_bytes
                )
                print(
                    f"PRIVATE_BYTES files=3000 plain_payload={plain_bytes} "
                    f"template_cold_before_clone={cold_template_bytes} "
                    f"first_seat={first_seat_private_bytes} "
                    f"warm_seat={warm_seat_private_bytes} "
                    f"cumulative_payload_allocation={cumulative_payload_allocation}"
                )
                assert plain_bytes > 8 * 1024 * 1024
                assert cold_template_bytes >= plain_bytes * 0.8
                assert first_seat_private_bytes < plain_bytes * 0.65
                assert warm_seat_private_bytes < plain_bytes * 0.65
            finally:
                if plain_lease is not None:
                    plain_lease.release()
                if cow_lease is not None:
                    cow_lease.release()
                if warm_lease is not None:
                    warm_lease.release()


def test_check_attr_batches_bound_by_bytes_not_count() -> None:
    """The batcher must split on pathname BYTES and preserve order exactly.

    The bound that matters is the kernel argument block, which is sized in
    bytes, so a count-based split would pass on short paths and blow ARG_MAX on
    long ones.
    """
    cap = cow._CHECK_ATTR_BATCH_BYTES
    short = [f"dir/file{index:04d}.txt".encode() for index in range(500)]
    batches = list(cow._check_attr_batches(short))
    assert batches, "a non-empty path list must yield at least one batch"
    assert [path for batch in batches for path in batch] == short
    for batch in batches:
        assert sum(len(path) + 1 for path in batch) <= cap

    # Each of these is just over half the cap, so no two fit together.
    chunky = [b"x" * (cap // 2 + 1) for _ in range(4)]
    chunky_batches = list(cow._check_attr_batches(chunky))
    assert [path for batch in chunky_batches for path in batch] == chunky
    assert all(len(batch) == 1 for batch in chunky_batches)

    # A single path larger than the whole cap still has to be emitted, alone.
    huge = [b"y" * (cap * 3)]
    assert list(cow._check_attr_batches(huge)) == [huge]

    assert list(cow._check_attr_batches([])) == []


def test_check_attr_never_passes_paths_on_stdin() -> None:
    """Regression guard: the ``--stdin`` form of this call deadlocks.

    Measured 2026-10-24 on a 17,156-path repository with no attribute source of
    any kind: one path through ``git check-attr --stdin`` returned in 0.06 s,
    500 paths never returned, and the hung ``git`` had used 0.01 s of CPU after
    28 minutes. Six such processes were found across the fleet, the oldest over
    five hours, each holding a dispatcher's seat locks. A timeout does not
    recover it -- ``Popen.communicate`` did not honour its own timeout against
    that child, and SIGKILL to the process group followed by a bounded reap did
    not return either -- so the only safe form is paths as arguments with stdin
    closed. This test fails if anyone reintroduces the pipe.
    """
    seen: dict[str, object] = {}
    real_popen = cow.subprocess.Popen

    class Recorder:
        def __init__(self, argv, **kwargs):
            seen["argv"] = list(argv)
            seen["stdin"] = kwargs.get("stdin")
            self._inner = real_popen(
                [cow.sys.executable, "-c", "pass"],
                stdout=cow.subprocess.PIPE,
                stderr=cow.subprocess.PIPE,
            )
            self.pid = self._inner.pid
            self.returncode = None

        def communicate(self, *args, **kwargs):
            out, err = self._inner.communicate()
            self.returncode = self._inner.returncode
            return out, err

    cow.subprocess.Popen = Recorder
    try:
        cow._check_attr_argv(Path("."), "HEAD", [b"one.txt", b"two.txt"])
    finally:
        cow.subprocess.Popen = real_popen

    argv = seen["argv"]
    assert "--stdin" not in argv, f"check-attr must not read paths from a pipe: {argv}"
    assert seen["stdin"] is cow.subprocess.DEVNULL, seen["stdin"]
    assert argv[:2] == ["git", "check-attr"], argv
    # Paths follow a literal "--" so a pathname starting with "-" is never
    # mistaken for an option.
    assert "--" in argv, argv
    assert argv[argv.index("--") + 1 :] == ["one.txt", "two.txt"], argv


@pytest.mark.parametrize(
    "timeout_result",
    [None, subprocess.TimeoutExpired(["git", "check-attr"], 2.0)],
    ids=["killed-child", "deadline"],
)
def test_check_attr_timeout_is_retryable_not_structural(
    monkeypatch: pytest.MonkeyPatch,
    timeout_result: subprocess.TimeoutExpired | None,
) -> None:
    monkeypatch.setattr(
        cow,
        "_git_bytes",
        lambda *_args, **_kwargs: subprocess.CompletedProcess(
            ["git", "ls-tree"], 0, b"path.txt\0", b""
        ),
    )

    def timeout(*_args, **_kwargs):
        if timeout_result is not None:
            raise timeout_result
        return None

    monkeypatch.setattr(cow, "_check_attr_argv", timeout)
    with pytest.raises(cow.CowFallback) as caught:
        cow._checkout_attributes(Path("."), "1" * 40)
    reason = caught.value.reason
    assert reason.startswith("check-attr timed out")
    assert not reason.startswith("conversion:")
    assert cow.retryable_failure(reason) is True


def test_checkout_attributes_returns_on_a_tree_that_deadlocked_the_pipe() -> None:
    """A path count that was fatal through ``--stdin`` must now return promptly.

    1200 paths is comfortably above the ~500 at which the pipe form stopped
    returning, and cheap to build.

    The probe runs in a SUBPROCESS, with its own session, killed by process
    group on timeout. A thread cannot be used here: the first version of this
    test used ``ThreadPoolExecutor`` and, against the unfixed module, the join
    on executor shutdown hung the whole suite instead of failing this one test
    -- a worker thread blocked in ``communicate`` is not interruptible and also
    blocks interpreter exit. A regression must FAIL this test, not wedge the
    gate, which is the same property this module is about.
    """
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo = root / "repo"
        repo.mkdir()
        init_repo(repo)
        for index in range(1200):
            shard = repo / f"shard{index % 24:02d}"
            shard.mkdir(exist_ok=True)
            (shard / f"file{index:05d}.txt").write_text(f"{index}\n", encoding="utf-8")
        git(repo, "add", "-A")
        git(repo, "commit", "-m", "many files")
        commit = git(repo, "rev-parse", "HEAD").strip()

        probe = (
            "import sys; sys.path.insert(0, %r);"
            "import goalflight_seat_cow as cow;"
            "from pathlib import Path;"
            "print(cow._checkout_attributes(Path(%r), %r))"
            % (str(ROOT / "scripts"), str(repo), commit)
        )
        child = subprocess.Popen(
            [sys.executable, "-c", probe],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            text=True,
        )
        try:
            out, err = child.communicate(timeout=120)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(OSError):
                os.killpg(child.pid, 9)
            with contextlib.suppress(subprocess.TimeoutExpired):
                child.communicate(timeout=20)
            raise AssertionError(
                "_checkout_attributes did not return for 1200 paths in 120s; "
                "the check-attr call is blocking again"
            ) from None

    assert child.returncode == 0, f"probe failed: {err[-2000:]}"
    # No .gitattributes anywhere in the tree, so no rule can match any path.
    assert len(out.strip()) == 64, f"expected SHA-256, got {out.strip()!r}; stderr={err[-500:]}"


def main() -> None:
    tests = [
        test_clonefile_detector_distinguishes_copy,
        test_check_attr_batches_bound_by_bytes_not_count,
        test_check_attr_never_passes_paths_on_stdin,
        test_checkout_attributes_returns_on_a_tree_that_deadlocked_the_pipe,
        test_clonefile_support_rejects_non_darwin,
        test_flag_off_matches_manual_sparse_seat,
        test_invalid_flag_stays_off,
        test_absent_cow_templates_defaults_on,
        test_missing_project_cow_entry_defaults_on,
        test_cow_seat_matches_plain_seat,
        test_cow_checkout_modes_match_umask,
        test_cow_normalizes_symlink_and_gitlink_only_directories,
        test_shared_repository_modes_use_plain_checkout_for_extended_values,
        test_template_reuses_after_empty_commits_until_byte_bound,
        test_equal_commits_skip_byte_measurement,
        test_zero_byte_template_does_not_rebuild_repeatedly,
        test_divergent_bases_reuse_one_generation,
        test_older_base_reuses_current_generation,
        test_stale_generation_rebuilds_before_fresh_seat_clone,
        test_dirty_template_is_never_published,
        test_ignored_payload_junk_falls_back_without_inheriting_it,
        test_flag_off_does_not_reprobe_branch,
        test_fallback_keeps_the_seat_without_a_second_probe,
        test_clone_failure_falls_back_without_residue,
        test_read_tree_failure_falls_back_without_residue,
        test_refresh_failure_repairs_in_place,
        test_missing_template_falls_back_without_residue,
        test_non_apfs_falls_back_without_residue,
        test_missing_clone_id_is_full_copy,
        test_flag_key_uses_resolved_repo_path,
        test_retired_profile_keeps_lock_inode_and_drops_crashed_staging,
        test_evidence_write_failure_keeps_verified_seat,
        test_repair_failure_skips_slot_without_removing_it,
        test_undeletable_checkout_stays_put_and_keeps_the_repo_clean,
        test_undeletable_admin_file_repairs_the_same_seat,
        test_working_tree_encoding_attribute_is_blocked,
        test_eol_lf_preserves_crlf_blob_on_real_checkout,
        test_conversion_config_ignores_git_config_but_keeps_count_overrides,
        test_template_config_change_during_checkout_uses_plain_bytes,
        test_seat_config_change_during_checkout_uses_plain_bytes,
        test_context_mismatch_keeps_ready_generation,
        test_attribute_diff_error_fails_retryably_without_retiring_parent,
        test_repo_wide_text_eol_cow_seat_matches_fresh_checkout,
        test_template_git_mismatch_falls_back_to_fresh_checkout,
        test_cow_repairs_changed_payload_path,
        test_attributes_change_matches_plain_seat_bytes,
        test_nested_attribute_changes_seed_and_match_fresh_checkout,
        test_root_attribute_changes_seed_and_match_fresh_checkout,
        test_parent_attribute_macros_rewrite_effective_paths,
        test_dirty_remint_clone_repairs_from_index_and_stays_seeded,
        test_info_attributes_filter_uses_plain,
        test_filter_named_unspecified_uses_plain,
        test_global_attributes_eol_uses_cow,
        test_autocrlf_uses_plain_checkout_for_new_and_reused_seats,
        test_attr_tree_uses_plain,
        test_quoted_attribute_uses_cow,
        test_bare_cr_attribute_separator_uses_cow,
        test_attributes_file_trailing_space_uses_cow,
        test_includeif_symlinks_false_uses_plain,
        test_smudge_filter_config_uses_plain,
        test_failing_post_checkout_hook_runs_once,
        test_verification_failure_falls_back_to_full_seat,
        test_persistent_checkout_failure_skips_without_removing_the_seat,
        test_missing_reader_lock_is_not_recreated,
        test_generation_lookup_failure_falls_back,
        test_concurrent_build_does_not_tear_a_clone,
        test_measured_write_bytes_for_three_thousand_file_seat,
    ]
    for test in tests:
        try:
            test()
        except BaseException as exc:
            if exc.__class__.__name__ == "Skipped":
                print(f"SKIP {test.__name__}: {exc}")
                continue
            raise
        print(f"PASS {test.__name__}")


if __name__ == "__main__":
    main()
