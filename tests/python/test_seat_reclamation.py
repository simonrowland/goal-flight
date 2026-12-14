"""Seat reuse requires terminal state and a dead worker generation."""

import json
import asyncio
import fcntl
import hashlib
import os
import random
import shutil
import subprocess
import sys
import time
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_dispatch_worktree_pool import (
    _make_repo,
    _git,
    _env,
    _dispatch_cmd,
    _seat_payload_stash,
)
import goalflight_dispatch as dispatch
import goalflight_ledger as ledger
import goalflight_worktree_pool as pool
from test_worktree_seat_pool import _rewrite_seat_holder_as_dead


@pytest.fixture
def holder(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    repo = _make_repo(tmp_path)
    lease = pool.acquire_worktree_seat(repo, "old", controller_label="owner")
    path = lease.path
    lease.release()
    row = {"dispatch_id": "old", "state": "complete", "controller_label": "owner",
           "worker_pid": 34567, "worker_identity": {"pid": 34567, "start_token": "old-token"}}
    monkeypatch.setattr(ledger, "read_record", lambda ident: row if ident == "old" else None)
    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", lambda pid, token: False)
    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda *, timeout_s: [])
    return repo, path, row


def _move_seat_to_legacy(repo, path, slot):
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    legacy_path = repo / "worktrees" / "legacy" / slot
    legacy_path.parent.mkdir(parents=True, exist_ok=True)
    _git(repo, "worktree", "move", str(path), str(legacy_path))
    legacy_lock = pool._seat_lock_root(repo, controller_label="legacy") / f"{slot}.lock"
    legacy_lock.parent.mkdir(parents=True, exist_ok=True)
    global_lock.replace(legacy_lock)

    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    entry = registry["locks"].pop(pool._lock_registry_key(global_lock))
    registry["locks"][pool._lock_registry_key(legacy_lock)] = entry
    registry_path.write_text(json.dumps(registry))
    return legacy_path


def _quarantine_diff_git(repo, *args, env=None, input_bytes=None):
    result = subprocess.run(
        ["git", *args],
        cwd=repo,
        env=env,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"git {' '.join(args)} failed: "
            f"{result.stderr.decode('utf-8', 'replace') or result.stdout.decode('utf-8', 'replace')}"
        )
    return result


def _old_quarantine_diff_accepts(repo, paths, env, *, runner=subprocess.run):
    """The pre-batching per-path decision, retained as a differential oracle."""
    for path in paths:
        command = ["git", "diff", "--quiet", "--no-ext-diff", "--", path]
        if isinstance(path, str) and any("\udc80" <= char <= "\udcff" for char in path):
            command = [os.fsencode(argument) for argument in command]
        try:
            result = runner(
                command,
                cwd=repo,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
            )
        except subprocess.SubprocessError:
            return False
        if result.returncode != 0:
            return False
    return True


def _new_quarantine_diff_accepts(repo, paths, env):
    try:
        pool._verify_quarantine_paths(repo, paths, env=env)
    except pool.WorktreeSeatResetRefused as exc:
        return False, str(exc)
    return True, ""


def test_quarantine_raw_diff_matches_old_per_path_decision(tmp_path, monkeypatch):
    repo = _make_repo(tmp_path)
    # The deployed per-path call did not set GIT_LITERAL_PATHSPECS.
    oracle_env = os.environ.copy()
    oracle_env.pop("GIT_LITERAL_PATHSPECS", None)
    literal_env = {**oracle_env, "GIT_LITERAL_PATHSPECS": "1"}
    tracked_names = [
        "modified.txt",
        "deleted.txt",
        "type.txt",
        "mode.txt",
        "node",
        "symlink.txt",
        "conflict.txt",
        "ignored.bin",
        "newline\nname.txt",
        "-leading.txt",
        ":(exclude)tracked.txt",
        "note[1]",
        "note1",
        "note.txt",
        "star*name.txt",
        "starXname.txt",
        "question?name.txt",
        "questionXname.txt",
        "back\\slash.txt",
        "trailing/child.txt",
        "filter.txt",
        "clean-filter.txt",
        "temp-index.txt",
        "vanish.txt",
        "assume.txt",
        "skip.txt",
        *[f"mix-{index:03d}.txt" for index in range(32)],
    ]
    for name in tracked_names:
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"base\n")
    (repo / ".gitignore").write_text("ignored.bin\n", encoding="utf-8")
    (repo / ".gitattributes").write_text(
        "filter.txt diff=quarantine-textconv\n"
        "clean-filter.txt filter=quarantine-clean\n",
        encoding="utf-8",
    )
    (repo / "ignored.bin").write_bytes(b"ignored base\n")
    _quarantine_diff_git(
        repo, "config", "filter.quarantine-clean.clean", "sed 's/changed/base/'",
        env=literal_env,
    )
    _quarantine_diff_git(
        repo, "config", "filter.quarantine-clean.smudge", "cat", env=literal_env
    )
    _quarantine_diff_git(
        repo, "config", "filter.quarantine-clean.required", "true", env=literal_env
    )
    _quarantine_diff_git(repo, "add", "--", ".gitignore", ".gitattributes", env=literal_env)
    _quarantine_diff_git(repo, "add", "-f", "--", "ignored.bin", env=literal_env)
    _quarantine_diff_git(repo, "add", "--", *tracked_names, env=literal_env)
    _quarantine_diff_git(repo, "config", "core.filemode", "true", env=literal_env)
    _quarantine_diff_git(
        repo, "config", "diff.quarantine-textconv.textconv", "sed 's/base/converted/'",
        env=literal_env,
    )
    _quarantine_diff_git(repo, "config", "diff.external", "false", env=literal_env)

    submodule_source = tmp_path / "submodule-source"
    submodule_source.mkdir()
    _quarantine_diff_git(submodule_source, "init", "-b", "main")
    _quarantine_diff_git(submodule_source, "config", "user.email", "test@example.invalid")
    _quarantine_diff_git(submodule_source, "config", "user.name", "Test")
    (submodule_source / "payload.txt").write_text("base\n", encoding="utf-8")
    _quarantine_diff_git(submodule_source, "add", "payload.txt")
    _quarantine_diff_git(submodule_source, "commit", "-m", "base")
    _quarantine_diff_git(
        repo, "-c", "protocol.file.allow=always", "submodule", "add",
        str(submodule_source), "submodule", env=literal_env,
    )
    _quarantine_diff_git(
        repo / "submodule", "config", "user.email", "test@example.invalid"
    )
    _quarantine_diff_git(repo / "submodule", "config", "user.name", "Test")
    _quarantine_diff_git(repo, "commit", "-am", "differential fixture", env=literal_env)

    weird_bytes_path = b"nonutf-\xff.txt"
    weird_bytes_name = os.fsdecode(weird_bytes_path)
    weird_blob = _quarantine_diff_git(
        repo, "hash-object", "-w", "--stdin", env=literal_env, input_bytes=b"base\n"
    ).stdout.strip()
    add_weird_path = subprocess.run(
        [b"git", b"update-index", b"--add", b"--cacheinfo",
         b"100644," + weird_blob + b"," + weird_bytes_path],
        cwd=repo,
        env=literal_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert add_weird_path.returncode == 0, add_weird_path.stderr

    temp_index = tmp_path / "quarantine.index"
    real_index = Path(
        _quarantine_diff_git(repo, "rev-parse", "--git-path", "index")
        .stdout.decode()
        .strip()
    )
    if not real_index.is_absolute():
        real_index = repo / real_index

    def fresh_index():
        shutil.copyfile(real_index, temp_index)
        return {**oracle_env, "GIT_INDEX_FILE": str(temp_index)}

    def compare(paths, *, setup=None):
        env = fresh_index()
        if setup is not None:
            setup(env)
        old_accepts = _old_quarantine_diff_accepts(repo, paths, env)
        new_accepts, message = _new_quarantine_diff_accepts(repo, paths, env)
        assert new_accepts is old_accepts, (paths, old_accepts, new_accepts, message)
        if not new_accepts:
            assert any(repr(path) in message for path in paths), message
        return new_accepts

    cases = [
        (
            "modified.txt",
            lambda path, _env: path.write_bytes(b"modified\n"),
            False,
        ),
        ("deleted.txt", lambda path, _env: path.unlink(), False),
        (
            "type.txt",
            lambda path, _env: (
                path.unlink(), path.mkdir(), (path / "child").write_text("x")
            ),
            False,
        ),
        ("mode.txt", lambda path, _env: path.chmod(0o755), False),
        (
            "symlink.txt",
            lambda path, _env: (path.unlink(), path.symlink_to("target")),
            False,
        ),
        (
            "ignored.bin",
            lambda path, _env: path.write_bytes(b"ignored changed\n"),
            False,
        ),
        (
            "newline\nname.txt",
            lambda path, _env: path.write_bytes(b"newline changed\n"),
            False,
        ),
        (
            "-leading.txt",
            lambda path, _env: path.write_bytes(b"leading changed\n"),
            False,
        ),
        # The exclude-only pathspec still selects the missing indexed byte path.
        (
            ":(exclude)tracked.txt",
            lambda path, _env: path.write_bytes(b"magic changed\n"),
            False,
        ),
        (
            "filter.txt",
            lambda path, _env: path.write_bytes(b"textconv changed\n"),
            False,
        ),
        ("vanish.txt", lambda path, _env: path.unlink(), False),
    ]
    for name, mutate, expected in cases:
        target = repo / name
        try:
            mutate(target, None)
            assert compare([name]) is expected
        finally:
            if target.is_dir() and not target.is_symlink():
                shutil.rmtree(target)
            elif target.is_symlink() or target.exists():
                target.unlink()
            target.write_bytes(b"base\n")
            target.chmod(0o644)

    note1 = repo / "note1"
    note1.write_bytes(b"changed through the note[1] pathspec\n")
    assert not compare(["note[1]"])
    note1.write_bytes(b"base\n")

    note_lower = repo / "note.txt"
    note_lower.write_bytes(b"changed through case-insensitive pathspec\n")
    icase_env = fresh_index()
    icase_env["GIT_ICASE_PATHSPECS"] = "1"
    old_accepts = _old_quarantine_diff_accepts(repo, ["NOTE.txt"], icase_env)
    new_accepts, message = _new_quarantine_diff_accepts(
        repo, ["NOTE.txt"], icase_env
    )
    assert new_accepts is old_accepts is False, message
    note_lower.write_bytes(b"base\n")

    for pathspec, matching_path in (
        ("star*name.txt", "starXname.txt"),
        ("question?name.txt", "questionXname.txt"),
    ):
        matching_target = repo / matching_path
        matching_target.write_bytes(b"changed through wildcard pathspec\n")
        assert not compare([pathspec])
        matching_target.write_bytes(b"base\n")

    backslash_path = repo / "back\\slash.txt"
    backslash_path.write_bytes(b"backslash path changed\n")
    assert compare(["back\\slash.txt"]) is _old_quarantine_diff_accepts(
        repo, ["back\\slash.txt"], fresh_index()
    )
    backslash_path.write_bytes(b"base\n")

    trailing_child = repo / "trailing" / "child.txt"
    trailing_child.write_bytes(b"changed beneath trailing slash\n")
    assert not compare(["trailing/"])
    trailing_child.write_bytes(b"base\n")

    def replace_file_with_directory_and_edit_late(env):
        node = repo / "node"
        node.unlink()
        node.mkdir()
        late = node / "late"
        late.write_bytes(b"staged directory child\n")
        _quarantine_diff_git(
            repo, "add", "-A", "--", "node", env=env
        )
        late.write_bytes(b"late edit after staging\n")

    node = repo / "node"
    try:
        assert not compare(
            ["node"], setup=replace_file_with_directory_and_edit_late
        )
    finally:
        if node.is_dir():
            shutil.rmtree(node)
        node.write_bytes(b"base\n")
        node.chmod(0o644)

    try:
        assert not compare([weird_bytes_name])
    finally:
        remove_weird_path = subprocess.run(
            [b"git", b"update-index", b"--force-remove", b"--", weird_bytes_path],
            cwd=repo,
            env=literal_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        assert remove_weird_path.returncode == 0, remove_weird_path.stderr

    def stage_and_change_untracked(env):
        target = repo / "untracked.txt"
        target.write_bytes(b"staged\n")
        _quarantine_diff_git(repo, "add", "--", "untracked.txt", env=env)
        target.write_bytes(b"changed after stage\n")

    try:
        assert not compare(["untracked.txt"], setup=stage_and_change_untracked)
    finally:
        (repo / "untracked.txt").unlink(missing_ok=True)

    def intent_to_add_then_change(env):
        target = repo / "intent.txt"
        target.write_bytes(b"intent staged\n")
        _quarantine_diff_git(repo, "add", "-N", "--", "intent.txt", env=env)
        target.write_bytes(b"intent changed\n")

    try:
        assert not compare(["intent.txt"], setup=intent_to_add_then_change)
    finally:
        (repo / "intent.txt").unlink(missing_ok=True)

    def conflicting_index(env):
        _quarantine_diff_git(repo, "update-index", "--force-remove", "--", "conflict.txt", env=env)
        blob_ids = []
        for content in (b"base\n", b"ours\n", b"theirs\n"):
            blob_ids.append(
                _quarantine_diff_git(repo, "hash-object", "-w", "--stdin", env=env, input_bytes=content)
                .stdout.decode().strip()
            )
        index_info = b"".join(
            f"100644 {oid} {stage}\tconflict.txt\0".encode()
            for stage, oid in enumerate(blob_ids, start=1)
        )
        _quarantine_diff_git(repo, "update-index", "-z", "--index-info", env=env, input_bytes=index_info)

    assert not compare(["conflict.txt"], setup=conflicting_index)

    submodule_head = _quarantine_diff_git(repo / "submodule", "rev-parse", "HEAD").stdout.decode().strip()
    submodule_file = repo / "submodule" / "payload.txt"
    submodule_file.write_text("submodule changed\n", encoding="utf-8")
    _quarantine_diff_git(repo / "submodule", "add", "payload.txt")
    _quarantine_diff_git(repo / "submodule", "commit", "-m", "new submodule head")
    assert not compare(["submodule"])
    assert not compare(["submodule/"])
    _quarantine_diff_git(repo / "submodule", "checkout", "--detach", submodule_head)

    nested_repo = repo / "untracked-nested-repo"
    nested_repo.mkdir()
    _quarantine_diff_git(nested_repo, "init", "-b", "main")
    _quarantine_diff_git(
        nested_repo, "config", "user.email", "test@example.invalid"
    )
    _quarantine_diff_git(
        nested_repo, "config", "user.name", "Test"
    )
    (nested_repo / "payload.txt").write_text("nested repository\n", encoding="utf-8")
    _quarantine_diff_git(nested_repo, "add", "payload.txt")
    _quarantine_diff_git(nested_repo, "commit", "-m", "nested base")
    assert compare(["untracked-nested-repo"])
    assert compare(["untracked-nested-repo/"])

    embedded_repo = repo / "embedded-repo"

    def stage_embedded_repo_then_advance_head(env):
        embedded_repo.mkdir()
        _quarantine_diff_git(embedded_repo, "init", "-b", "main")
        _quarantine_diff_git(
            embedded_repo, "config", "user.email", "test@example.invalid"
        )
        _quarantine_diff_git(
            embedded_repo, "config", "user.name", "Test"
        )
        payload = embedded_repo / "payload.txt"
        payload.write_text("staged embedded repository\n", encoding="utf-8")
        _quarantine_diff_git(embedded_repo, "add", "payload.txt")
        _quarantine_diff_git(embedded_repo, "commit", "-m", "embedded base")
        _quarantine_diff_git(repo, "add", "--", "embedded-repo", env=env)
        payload.write_text("advanced embedded repository\n", encoding="utf-8")
        _quarantine_diff_git(embedded_repo, "add", "payload.txt")
        _quarantine_diff_git(
            embedded_repo, "commit", "-m", "advance embedded HEAD"
        )

    try:
        assert not compare(
            ["embedded-repo"], setup=stage_embedded_repo_then_advance_head
        )
    finally:
        shutil.rmtree(embedded_repo, ignore_errors=True)

    clean_filtered = repo / "clean-filter.txt"
    clean_filtered.write_bytes(b"changed\n")
    assert compare(["clean-filter.txt"])
    clean_filtered.write_bytes(b"base\n")

    target = repo / "temp-index.txt"
    target.write_bytes(b"staged only in temporary index\n")
    temp_index_env = fresh_index()
    _quarantine_diff_git(repo, "add", "--", "temp-index.txt", env=temp_index_env)
    target.write_bytes(b"base\n")
    old_accepts = _old_quarantine_diff_accepts(repo, ["temp-index.txt"], temp_index_env)
    new_accepts, message = _new_quarantine_diff_accepts(repo, ["temp-index.txt"], temp_index_env)
    assert new_accepts is old_accepts is False, message
    target.write_bytes(b"base\n")

    dirty_empty = repo / "modified.txt"
    dirty_empty.write_bytes(b"dirty with empty path set\n")
    empty_env = fresh_index()
    assert _old_quarantine_diff_accepts(repo, [], empty_env)
    with monkeypatch.context() as empty_patch:
        empty_patch.setattr(
            pool,
            "_git_proc",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                AssertionError("empty verification list must not run Git")
            ),
        )
        assert _new_quarantine_diff_accepts(repo, [], empty_env) == (True, "")
    dirty_empty.write_bytes(b"base\n")

    for flag, reset_flag, name in (
        ("--assume-unchanged", "--no-assume-unchanged", "assume.txt"),
        ("--skip-worktree", "--no-skip-worktree", "skip.txt"),
    ):
        _quarantine_diff_git(repo, "update-index", flag, "--", name, env=literal_env)
        (repo / name).write_bytes(b"hidden index change\n")
        assert compare([name])
        with pytest.raises(pool.WorktreeSeatResetRefused) as refusal:
            pool._precheck_quarantine_worktree(repo, seat_name="differential")
        assert "hidden index entry" in str(refusal.value) and name in str(refusal.value)
        (repo / name).write_bytes(b"base\n")
        _quarantine_diff_git(repo, "update-index", reset_flag, "--", name, env=literal_env)

    seed = 1398
    rng = random.Random(seed)
    print(f"quarantine differential seed={seed} random_mixes=300", flush=True)
    mix_names = [f"mix-{index:03d}.txt" for index in range(32)]
    for _iteration in range(300):
        env = fresh_index()
        selected = rng.sample(mix_names, rng.randrange(0, 7))
        bystander = next(name for name in mix_names if name not in selected)
        try:
            if rng.randrange(2):
                (repo / bystander).write_bytes(b"outside selected paths\n")
            for name in selected:
                target = repo / name
                operation = rng.choice(("same", "modify", "delete", "mode", "symlink"))
                if operation == "modify":
                    target.write_bytes(f"changed-{rng.randrange(1 << 30)}\n".encode())
                elif operation == "delete":
                    target.unlink()
                elif operation == "mode":
                    target.chmod(0o755)
                elif operation == "symlink":
                    target.unlink()
                    target.symlink_to("mix-target")
            old_accepts = _old_quarantine_diff_accepts(repo, selected, env)
            new_accepts, message = _new_quarantine_diff_accepts(repo, selected, env)
            assert new_accepts is old_accepts, (seed, selected, old_accepts, message)
            if not new_accepts:
                assert any(repr(path) in message for path in selected), message
        finally:
            for name in {*selected, bystander}:
                target = repo / name
                if target.is_symlink() or target.exists():
                    target.unlink()
                target.write_bytes(b"base\n")
                target.chmod(0o644)

    large_paths = [f"absent-{index}" for index in range(100_001)]
    stub_old_calls = 0

    def clean_git_stub(args, **_kwargs):
        nonlocal stub_old_calls
        stub_old_calls += 1
        return subprocess.CompletedProcess(args, 0, b"", b"")

    assert _old_quarantine_diff_accepts(repo, large_paths, fresh_index(), runner=clean_git_stub)
    assert stub_old_calls == len(large_paths)
    raw_diff_calls = []

    def clean_raw_diff_stub(cwd, *args, **kwargs):
        raw_diff_calls.append((cwd, args, kwargs))
        return subprocess.CompletedProcess(["git", *args], 0, "", "")

    monkeypatch.setattr(pool, "_git_proc", clean_raw_diff_stub)
    assert pool._verify_quarantine_paths(repo, large_paths, env=fresh_index()) is None
    assert len(raw_diff_calls) == 1
    assert raw_diff_calls[0][2]["timeout"] == pool.SEAT_RESET_GIT_TIMEOUT_S


@pytest.mark.parametrize(
    "returncode, detail", [(128, "git failed"), (124, "timed out"), (0, "warning")]
)
def test_quarantine_batched_diff_fails_closed_on_git_errors(
    tmp_path, monkeypatch, returncode, detail
):
    repo = _make_repo(tmp_path)
    def failed_git(cwd, *args, **kwargs):
        assert kwargs["timeout"] == pool.SEAT_RESET_GIT_TIMEOUT_S
        return subprocess.CompletedProcess(["git", *args], returncode, "", detail)

    monkeypatch.setattr(pool, "_git_proc", failed_git)
    with pytest.raises(pool.WorktreeSeatResetRefused, match="tracked.txt"):
        pool._verify_quarantine_paths(repo, ["tracked.txt"], env=os.environ.copy())


def test_quarantine_raw_diff_runs_before_pathspec_fallback(tmp_path, monkeypatch):
    calls = []
    env = os.environ.copy()
    for name in (
        "GIT_ICASE_PATHSPECS",
        "GIT_GLOB_PATHSPECS",
        "GIT_NOGLOB_PATHSPECS",
        "GIT_LITERAL_PATHSPECS",
    ):
        env.pop(name, None)

    def clean_git(_cwd, *args, **_kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(["git", *args], 0, "", "")

    monkeypatch.setattr(pool, "_git_proc", clean_git)
    assert pool._verify_quarantine_paths(
        tmp_path, ["tracked.txt", "note[1]"], env=env
    ) is None
    assert calls == [
        ("diff", "--raw", "-z", "--no-ext-diff", "--no-renames"),
        ("diff", "--quiet", "--no-ext-diff", "--", "note[1]"),
    ]


def test_terminal_holder_pins_head_and_dirty_files(holder):
    repo, path, row = holder
    (path / "tracked.txt").write_text("committed\n")
    _git(path, "commit", "-am", "worker change")
    head = _git(path, "rev-parse", "HEAD")
    (path / "tracked.txt").write_text("dirty\n")
    (path / "new.txt").write_text("untracked\n")
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
        head_refs = _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/old/head-*",
        ).splitlines()
        assert len(head_refs) == 1
        assert _git(repo, "rev-parse", head_refs[0]) == head
        refs = _git(repo, "for-each-ref", "--format=%(refname)", "refs/goalflight/keep/old/dirty-*").splitlines()
        assert len(refs) == 1
        assert _git(repo, "show", refs[0] + ":tracked.txt") == "dirty"
        stash = _seat_payload_stash(path, "old") / "payload"
        assert (stash / "new.txt").read_text() == "untracked\n"
        assert _git(path, "status", "--porcelain") == ""


@pytest.mark.parametrize("live", [True, None])
def test_terminal_live_or_unknown_holder_retained(holder, monkeypatch, live):
    repo, path, row = holder
    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", lambda pid, token: live)
    before = _git(path, "rev-parse", "HEAD")
    (path / "new.txt").write_text("untouched")
    with pytest.raises(pool.WorktreeSeatUnavailable):
        pool.acquire_worktree_seat(repo, "next")
    assert _git(path, "rev-parse", "HEAD") == before
    assert _git(path, "branch", "--show-current") == "worktree/old"
    assert (path / "new.txt").read_text() == "untouched"


@pytest.mark.parametrize("state", ["running", "unknown"])
def test_nonterminal_holder_retained(holder, state):
    repo, path, row = holder
    row["state"] = state
    with pytest.raises(pool.WorktreeSeatUnavailable):
        pool.acquire_worktree_seat(repo, "next")


def test_quarantine_failure_preserves_real_index(holder, monkeypatch):
    repo, path, row = holder
    (path / ".gitignore").write_text("*.bin\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore binary files")
    (path / "valuable.bin").write_text("staged ignored\n")
    _git(path, "add", "-f", "valuable.bin")
    (path / "tracked.txt").write_text("unstaged\n")
    original = _git(path, "diff", "--cached")
    real_git = pool._git
    injected_refs = []

    def fail_ref(cwd, *args, **kwargs):
        if (
            args[0] == "update-ref"
            and len(args) > 2
            and args[2].startswith("refs/goalflight/keep/old/dirty-")
        ):
            injected_refs.append(args[2])
            raise pool.WorktreeSeatError("pin failed")
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git", fail_ref)
    with pytest.raises(pool.WorktreeSeatError):
        pool.acquire_worktree_seat(repo, "next")
    assert len(injected_refs) == 1
    assert _git(path, "diff", "--cached") == original
    assert (path / "tracked.txt").read_text() == "unstaged\n"


def test_quarantine_preserves_force_staged_ignored_file(holder):
    repo, path, row = holder
    (path / ".gitignore").write_text("*.bin\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore binary files")
    (path / "valuable.bin").write_text("keep this\n")
    _git(path, "add", "-f", "valuable.bin")
    (path / "tracked.txt").write_text("ordinary edit\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        refs = _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/old/dirty-*",
        ).splitlines()
        assert len(refs) == 1
        assert _git(repo, "show", refs[0] + ":valuable.bin") == "keep this"


def test_quarantine_preserves_tracked_goalflight_edits(holder):
    repo, path, row = holder
    notes = path / ".goal-flight" / "seat" / "memory.md"
    notes.parent.mkdir(parents=True)
    notes.write_text("committed\n")
    _git(path, "add", "-f", ".goal-flight/seat/memory.md")
    _git(path, "commit", "-m", "track seat note")
    notes.write_text("unique unstaged\n")
    staged = path / ".goal-flight" / "seat" / "staged.md"
    staged.write_text("keep staged\n")
    _git(path, "add", "-f", ".goal-flight/seat/staged.md")

    with pool.acquire_worktree_seat(repo, "next"):
        refs = _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/old/dirty-*",
        ).splitlines()
        assert len(refs) == 1
        assert _git(repo, "show", refs[0] + ":.goal-flight/seat/memory.md") == "unique unstaged"
        assert _git(repo, "show", refs[0] + ":.goal-flight/seat/staged.md") == "keep staged"


def test_ignored_collision_retains_seat(holder):
    repo, path, row = holder
    base_collision = repo / "generated"
    base_collision.mkdir()
    (base_collision / "out.bin").write_text("base\n")
    _git(repo, "add", "generated/out.bin")
    _git(repo, "commit", "-m", "add base collision")
    collision = path / "generated"
    (path / ".gitignore").write_text("generated/out.bin\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "add ignored collision")
    collision.mkdir()
    (collision / "out.bin").write_text("must survive\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    stash = _seat_payload_stash(path, "old") / "payload"
    assert (stash / "generated" / "out.bin").read_text() == "must survive\n"
    assert (collision / "out.bin").read_text() == "base\n"


def test_ignored_head_collision_retains_seat(holder):
    repo, path, row = holder
    artifact = path / "artifact"
    artifact.mkdir()
    (artifact / "file").write_text("tracked\n")
    _git(path, "add", "artifact/file")
    _git(path, "commit", "-m", "track artifact")
    (path / ".gitignore").write_text("artifact\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore artifact")
    (artifact / "file").unlink()
    artifact.rmdir()
    artifact.write_text("must survive reset\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    stash = _seat_payload_stash(path, "old") / "payload"
    assert (stash / "artifact").read_text() == "must survive reset\n"
    assert not artifact.exists()
    assert _git(path, "branch", "--show-current") == "worktree/next"
    head_refs = _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        "refs/goalflight/keep/old/head-*",
    ).splitlines()
    quarantine_refs = _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        "refs/heads/goalflight/quarantine/s-1-old-*",
    ).splitlines()
    assert len(head_refs) == len(quarantine_refs) == 1
    assert _git(repo, "show", head_refs[0] + ":artifact/file") == "tracked"


@pytest.mark.parametrize(
    (
        "ignore_pattern",
        "tracked_path",
        "ignored_path",
        "ignored_is_file",
        "target_ignores",
    ),
    [
        (
            "__pycache__/",
            "rf/coupling/tracked.py",
            "rf/coupling/__pycache__",
            False,
            True,
        ),
        ("build/", "build/x", "build", False, False),
        ("out", "out/x", "out", True, False),
    ],
)
def test_ignored_paths_match_tree_collisions_exactly(
    holder, ignore_pattern, tracked_path, ignored_path, ignored_is_file, target_ignores
):
    repo, path, row = holder
    (path / ".gitignore").write_text(ignore_pattern + "\n")
    if ignored_path == "rf/coupling/__pycache__":
        anchor = path / "rf/coupling/existing.py"
        anchor.parent.mkdir(parents=True)
        anchor.write_text("existing\n")
        _git(path, "add", ".gitignore", "rf/coupling/existing.py")
    else:
        _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore reset fixture")

    target = repo / tracked_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("target\n")
    if target_ignores:
        (repo / ".gitignore").write_text(ignore_pattern + "\n")
        _git(repo, "add", ".gitignore", tracked_path)
    else:
        _git(repo, "add", tracked_path)
    _git(repo, "commit", "-m", "add reset fixture target")

    ignored = path / ignored_path
    if ignored_is_file:
        ignored.write_text("must survive reset\n")
    else:
        ignored.mkdir(parents=True)
        (ignored / "payload").write_text("must survive reset\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    stashed = _seat_payload_stash(path, "old") / "payload" / ignored_path
    if ignored_is_file:
        assert stashed.read_text() == "must survive reset\n"
    else:
        assert (stashed / "payload").read_text() == "must survive reset\n"


def test_ignored_descendant_survives_reset_when_rules_match(holder):
    repo, path, row = holder
    ignore_rules = "**/__pycache__/*.pyc\n"
    (path / ".gitignore").write_text(ignore_rules)
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore nested logs")

    (repo / ".gitignore").write_text(ignore_rules)
    target = repo / "docs/evidence/session/run-1/summary.md"
    target.parent.mkdir(parents=True)
    target.write_text("target file\n")
    _git(repo, "add", ".gitignore", "docs/evidence/session/run-1/summary.md")
    _git(repo, "commit", "-m", "add nested evidence")

    ignored = path / "docs/evidence/session/run-1/__pycache__/attempt.pyc"
    ignored.parent.mkdir(parents=True)
    expected = b"ignored output to preserve\x00\xff\n"
    ignored.write_bytes(expected)

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert (
        _seat_payload_stash(path, "old")
        / "payload"
        / "docs/evidence/session/run-1/__pycache__/attempt.pyc"
    ).read_bytes() == expected


def test_ignored_path_tracked_at_target_is_stashed(holder):
    repo, path, row = holder
    ignore_rules = "docs/evidence/**/*.log\n"
    (path / ".gitignore").write_text(ignore_rules)
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore nested logs")

    (repo / ".gitignore").write_text(ignore_rules)
    tracked = repo / "docs/evidence/session/run-1/attempt.log"
    tracked.parent.mkdir(parents=True)
    tracked.write_text("target file\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "add", "-f", "docs/evidence/session/run-1/attempt.log")
    _git(repo, "commit", "-m", "track ignored log")

    ignored = path / "docs/evidence/session/run-1/attempt.log"
    ignored.parent.mkdir(parents=True)
    expected = b"seat bytes to preserve\n"
    ignored.write_bytes(expected)

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert (
        _seat_payload_stash(path, "old")
        / "payload"
        / "docs/evidence/session/run-1/attempt.log"
    ).read_bytes() == expected


def test_ignored_path_not_ignored_by_target_rules_is_stashed(holder):
    repo, path, row = holder
    ignore_file = path / "docs/evidence/session/.gitignore"
    ignore_file.parent.mkdir(parents=True)
    ignore_file.write_text("*.log\n")
    _git(path, "add", "docs/evidence/session/.gitignore")
    _git(path, "commit", "-m", "ignore logs")

    target = repo / "docs/evidence/session/run-1/summary.md"
    target.parent.mkdir(parents=True)
    target.write_text("target file\n")
    _git(repo, "add", "docs/evidence/session/run-1/summary.md")
    _git(repo, "commit", "-m", "remove old ignore rules")

    ignored = path / "docs/evidence/session/run-1/attempt.log"
    ignored.parent.mkdir(parents=True)
    expected = b"seat bytes to preserve\n"
    ignored.write_bytes(expected)

    with pytest.raises(pool.WorktreeSeatResetRefused, match="ignored path"):
        pool._refuse_ignored_tree_collisions(
            path,
            head=_git(path, "rev-parse", "HEAD"),
            target=_git(repo, "rev-parse", "HEAD"),
        )

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert (
        _seat_payload_stash(path, "old")
        / "payload"
        / "docs/evidence/session/run-1/attempt.log"
    ).read_bytes() == expected


def test_ignored_path_under_tracked_parent_is_refused(tmp_path, monkeypatch):
    def fake_git_nul(_cwd, *args, **_kwargs):
        if args[0] == "ls-files":
            return "parent/child\0"
        return "parent\0"

    def fake_git_proc(_cwd, *args, **_kwargs):
        if args[:3] == ("config", "--bool", "core.ignorecase"):
            return subprocess.CompletedProcess(["git", *args], 1, stdout="", stderr="")
        if args[:4] == ("config", "--path", "--get", "core.excludesFile"):
            return subprocess.CompletedProcess(["git", *args], 1, stdout="", stderr="")
        raise AssertionError(args)

    monkeypatch.setattr(pool, "_git_nul", fake_git_nul)
    monkeypatch.setattr(pool, "_git_proc", fake_git_proc)
    with pytest.raises(pool.WorktreeSeatResetRefused, match="ignored path"):
        pool._refuse_ignored_tree_collisions(tmp_path, head="HEAD", target="target")


@pytest.mark.parametrize(
    ("ignore_pattern", "tracked_path", "ignored_path"),
    [
        ("*.pyc", "a/b", "a/b/c.pyc"),
        ("out", "out/x", "out"),
    ],
)
def test_forced_checkout_file_directory_conflicts_are_refused(
    holder, tmp_path, ignore_pattern, tracked_path, ignored_path
):
    repo, path, _row = holder
    (path / ".gitignore").write_text(ignore_pattern + "\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "add ignored checkout fixture")
    head = _git(path, "rev-parse", "HEAD")

    (repo / ".gitignore").write_text(ignore_pattern + "\n")
    target = repo / tracked_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("target bytes\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "add", "-f", tracked_path)
    _git(repo, "commit", "-m", "add conflicting target path")
    target_head = _git(repo, "rev-parse", "HEAD")

    # Exercise Git's exact forced checkout flags in an independent worktree to
    # prove this shape destroys the ignored payload when admitted.
    proof = tmp_path / "checkout-proof"
    _git(repo, "worktree", "add", "--detach", str(proof), head)
    payload = b"ignored bytes that checkout must not destroy\x00\xff\n"
    proof_ignored = proof / ignored_path
    proof_ignored.parent.mkdir(parents=True, exist_ok=True)
    proof_ignored.write_bytes(payload)
    assert not _git(proof, "check-ignore", "-q", ignored_path)
    _git(
        proof,
        "checkout",
        "--no-overwrite-ignore",
        "-f",
        "-B",
        "proof-target",
        target_head,
    )
    assert not proof_ignored.is_file()
    assert (proof / tracked_path).is_file()
    _git(repo, "worktree", "remove", "--force", str(proof))

    ignored = path / ignored_path
    ignored.parent.mkdir(parents=True, exist_ok=True)
    ignored.write_bytes(payload)
    with pytest.raises(pool.WorktreeSeatResetRefused, match="ignored path"):
        pool._refuse_ignored_tree_collisions(
            path, head=head, target=target_head
        )
    assert ignored.read_bytes() == payload


def test_changed_tracked_core_excludes_file_refuses_reset(holder):
    repo, path, _row = holder
    excludes = path / "global-ignore"
    excludes.write_text("*.log\n")
    _git(path, "add", "global-ignore")
    _git(path, "commit", "-m", "add tracked excludes file")
    _git(repo, "merge", "--ff-only", "worktree/old")
    _git(path, "config", "core.excludesFile", str(excludes))

    target_excludes = repo / "global-ignore"
    target_excludes.write_text("")
    _git(repo, "add", "global-ignore")
    _git(repo, "commit", "-m", "remove log exclude rule")
    target = _git(repo, "rev-parse", "HEAD")

    ignored = path / "attempt.log"
    ignored.write_bytes(b"seat log bytes\x00\xff\n")
    assert _git(path, "check-ignore", "-q", "attempt.log") == ""
    with pytest.raises(pool.WorktreeSeatResetRefused, match="ignored path"):
        pool._refuse_ignored_tree_collisions(
            path,
            head=_git(path, "rev-parse", "HEAD"),
            target=target,
        )
    assert ignored.read_bytes() == b"seat log bytes\x00\xff\n"


def test_unresolvable_core_excludes_file_refuses_reset(holder):
    repo, path, _row = holder
    (path / ".gitignore").write_text("*.log\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore logs")
    _git(repo, "merge", "--ff-only", "worktree/old")
    _git(path, "config", "core.excludesFile", str(path / "missing-ignore-file"))
    ignored = path / "attempt.log"
    ignored.write_bytes(b"seat log bytes\n")

    with pytest.raises(pool.WorktreeSeatResetRefused, match="core.excludesFile"):
        pool._refuse_ignored_tree_collisions(
            path,
            head=_git(path, "rev-parse", "HEAD"),
            target=_git(repo, "rev-parse", "HEAD"),
        )


def test_ignored_collision_config_timeout_retains_seat(tmp_path, monkeypatch):
    def fake_git_nul(_cwd, *args, **_kwargs):
        return "ignored\0" if args[0] == "ls-files" else "tree\0"

    def fake_git_proc(_cwd, *args, **_kwargs):
        return subprocess.CompletedProcess(
            ["git", *args], 124, stdout="", stderr="git command timed out"
        )

    monkeypatch.setattr(pool, "_git_nul", fake_git_nul)
    monkeypatch.setattr(pool, "_git_proc", fake_git_proc)
    with pytest.raises(
        pool.WorktreeSeatResetRefused, match="case-sensitivity.*timed out"
    ):
        pool._refuse_ignored_tree_collisions(
            tmp_path, head="HEAD", target="target", timeout=0.5
        )


def test_casefolded_ignored_collision_retains_seat(holder):
    repo, path, row = holder
    _git(repo, "config", "core.ignorecase", "true")
    (path / ".gitignore").write_text("foo\n")
    _git(path, "add", ".gitignore")
    _git(path, "commit", "-m", "ignore case collision")
    (repo / "Foo").write_text("target\n")
    _git(repo, "add", "Foo")
    _git(repo, "commit", "-m", "add case collision target")
    ignored = path / "foo"
    ignored.write_text("must survive\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert (
        _seat_payload_stash(path, "old") / "payload" / "foo"
    ).read_text() == "must survive\n"


def test_retained_legacy_ring_seat_counts_toward_cap(holder):
    repo, path, row = holder
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    legacy_path = repo / "worktrees" / "legacy" / "s-1"
    legacy_path.parent.mkdir(parents=True)
    _git(repo, "worktree", "move", str(path), str(legacy_path))
    legacy_lock = pool._seat_lock_root(repo, controller_label="legacy") / "s-1.lock"
    legacy_lock.parent.mkdir(parents=True)
    global_lock.replace(legacy_lock)
    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    global_key = pool._lock_registry_key(global_lock)
    legacy_key = pool._lock_registry_key(legacy_lock)
    registry_entry = registry["locks"].pop(global_key)
    registry["locks"][legacy_key] = registry_entry
    registry_path.write_text(json.dumps(registry))
    global_ring = pool._ring_state_path(pool._seat_lock_root(repo))
    if global_ring.exists():
        global_ring.unlink()

    (legacy_path / ".gitignore").write_text("build/\n")
    _git(legacy_path, "add", ".gitignore")
    _git(legacy_path, "commit", "-m", "ignore retained legacy fixture")
    target = repo / "build" / "x"
    target.parent.mkdir()
    target.write_text("target\n")
    _git(repo, "add", "build/x")
    _git(repo, "commit", "-m", "add retained legacy target")
    collision = legacy_path / "build"
    collision.mkdir()
    (collision / "payload").write_text("must survive\n")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == legacy_path
    assert not (repo / "worktrees" / "s-1").exists()
    stash = _seat_payload_stash(legacy_path, "old") / "payload"
    assert (stash / "build" / "payload").read_text() == "must survive\n"


@pytest.mark.parametrize("global_live", [False, True])
def test_global_and_legacy_seats_share_capacity(holder, monkeypatch, global_live):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo, path, old_row = holder
    legacy_path = _move_seat_to_legacy(repo, path, "s-1")
    lock_root = pool._seat_lock_root(repo)
    pool._write_ring_hwm(lock_root, 0)

    with pool.acquire_worktree_seat(repo, "global-old") as global_lease:
        global_path = global_lease.path

    global_row = {
        "dispatch_id": "global-old",
        "state": "complete",
        "controller_label": "owner",
        "worker_pid": 45678,
        "worker_identity": {"pid": 45678, "start_token": "global-token"},
    }
    records = {"old": old_row, "global-old": global_row}
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: bool(global_live and pid == 45678),
    )
    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda *, timeout_s: [])

    with pool.acquire_worktree_seat(repo, "next") as lease:
        if global_live:
            assert lease.path == legacy_path
        else:
            assert lease.path in {global_path, legacy_path}

    assert global_path.is_dir()
    assert legacy_path.is_dir()
    assert not (pool.repository_worktree_root(repo) / "s-2").exists()
    assert pool._read_ring_hwm(lock_root) == 1


def test_concurrent_allocators_recheck_capacity_under_mutation_lock(
    holder, monkeypatch, tmp_path
):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo, path, _row = holder
    legacy_path = _move_seat_to_legacy(repo, path, "s-1")
    lock_root = pool._seat_lock_root(repo)
    pool._write_ring_hwm(lock_root, 0)
    legacy_lock_path = (
        pool._seat_lock_root(repo, controller_label="legacy") / "s-1.lock"
    )
    legacy_lock_file = legacy_lock_path.open("r+", encoding="utf-8")
    fcntl.flock(legacy_lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    allocator_a_waiting = tmp_path / "allocator-a-waiting"
    allow_allocator_a = tmp_path / "allow-allocator-a"
    allocator_a_result = tmp_path / "allocator-a-result.json"
    scripts_path = Path(pool.__file__).parent
    script = "\n".join(
        [
            "import contextlib, json, sys, time",
            "from pathlib import Path",
            f"sys.path.insert(0, {str(scripts_path)!r})",
            "import goalflight_worktree_pool as pool",
            f"entered = Path({str(allocator_a_waiting)!r})",
            f"resume = Path({str(allow_allocator_a)!r})",
            "real_hold = pool._hold_worktree_mutation_lock",
            "@contextlib.contextmanager",
            "def pause_before_mutation(root, **kwargs):",
            "    entered.touch()",
            "    deadline = time.monotonic() + 30",
            "    while not resume.exists():",
            "        if time.monotonic() >= deadline:",
            "            raise TimeoutError('allocator A was not released')",
            "        time.sleep(0.01)",
            "    with real_hold(root, **kwargs) as release: yield release",
            "pool._hold_worktree_mutation_lock = pause_before_mutation",
            "try:",
            f"    lease = pool.acquire_worktree_seat(Path({str(repo)!r}), 'allocator-a')",
            "    result = {'seat': lease.path.name, 'path': str(lease.path)}",
            "    lease.release()",
            "except BaseException as exc:",
            "    result = {'error': type(exc).__name__, 'message': str(exc)}",
            f"Path({str(allocator_a_result)!r}).write_text(json.dumps(result))",
        ]
    )
    process = None
    lease_b = None
    try:
        process = subprocess.Popen(
            [sys.executable, "-c", script],
            env=os.environ.copy(),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 30
        while not allocator_a_waiting.exists() and process.poll() is None:
            if time.monotonic() >= deadline:
                break
            time.sleep(0.01)
        assert allocator_a_waiting.is_file(), "allocator A did not finish its census"

        lease_b = pool.acquire_worktree_seat(repo, "allocator-b")
        assert lease_b.path == pool.repository_worktree_root(repo) / "s-1"

        allow_allocator_a.touch()
        deadline = time.monotonic() + 30
        while not allocator_a_result.exists() and process.poll() is None:
            if time.monotonic() >= deadline:
                break
            time.sleep(0.01)
        assert allocator_a_result.is_file(), "allocator A did not finish"
        result_a = json.loads(allocator_a_result.read_text())
        assert result_a.get("error") == "WorktreeSeatUnavailable", result_a

        assert legacy_path.is_dir()
        assert (pool.repository_worktree_root(repo) / "s-1").is_dir()
        assert not (pool.repository_worktree_root(repo) / "s-2").exists()
        assert not (lock_root / "s-2.lock").exists()
        assert pool._ring_state_path(lock_root).is_file()
        assert pool._read_ring_hwm(lock_root) == 1
        assert _git(repo, "worktree", "list", "--porcelain").count("worktree ") == 3
        stdout, stderr = process.communicate(timeout=30)
        assert process.returncode == 0, f"{stdout}\n{stderr}"
    finally:
        allow_allocator_a.touch()
        if process is not None and process.poll() is None:
            try:
                process.communicate(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=10)
        if lease_b is not None:
            lease_b.release()
        fcntl.flock(legacy_lock_file.fileno(), fcntl.LOCK_UN)
        legacy_lock_file.close()


def test_reset_false_skips_live_legacy_holder(holder, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo, first_path, first_row = holder
    with pool.acquire_worktree_seat(repo, "second-old") as second_lease:
        second_path = second_lease.path

    first_legacy = _move_seat_to_legacy(repo, first_path, "s-1")
    second_legacy = _move_seat_to_legacy(repo, second_path, "s-2")
    lock_root = pool._seat_lock_root(repo)
    pool._write_ring_hwm(lock_root, 0)
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")

    second_row = {
        "dispatch_id": "second-old",
        "state": "complete",
        "controller_label": "owner",
        "worker_pid": 45678,
        "worker_identity": {"pid": 45678, "start_token": "second-token"},
    }
    records = {"old": first_row, "second-old": second_row}
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: pid == 34567,
    )
    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda *, timeout_s: [])

    with pool.acquire_worktree_seat(repo, "next", reset=False) as lease:
        assert lease.path == second_legacy

    assert _git(first_legacy, "branch", "--show-current") == "worktree/old"
    assert _git(second_legacy, "branch", "--show-current") == "worktree/second-old"


def test_unregistered_live_legacy_ring_lock_reports_holder_and_counts_toward_cap(
    holder, monkeypatch
):
    repo, path, row = holder
    row["state"] = "running"
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: True,
    )
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    legacy_path = repo / "worktrees" / "legacy" / "s-1"
    legacy_path.parent.mkdir(parents=True)
    _git(repo, "worktree", "move", str(path), str(legacy_path))
    legacy_lock = pool._seat_lock_root(repo, controller_label="legacy") / "s-1.lock"
    legacy_lock.parent.mkdir(parents=True)
    global_lock.replace(legacy_lock)

    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    registry["locks"].pop(pool._lock_registry_key(global_lock), None)
    registry["locks"].pop(
        pool._lock_registry_key(pool._seat_lock_root(repo) / "allocation.lock"),
        None,
    )
    registry_path.write_text(json.dumps(registry))

    with pytest.raises(pool.WorktreeSeatUnavailable) as caught:
        pool.acquire_worktree_seat(repo, "next")
    message = str(caught.value)
    assert "lock holder: s-1=unknown-dispatch" not in message
    assert "s-1=old controller=owner state=running worker_pid=34567" in message
    assert legacy_path.is_dir()


def test_unregistered_terminal_legacy_ring_lock_prefers_available_global_slot(
    holder, monkeypatch
):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo, path, _row = holder
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    legacy_path = repo / "worktrees" / "legacy" / "s-1"
    legacy_path.parent.mkdir(parents=True)
    _git(repo, "worktree", "move", str(path), str(legacy_path))
    legacy_lock = pool._seat_lock_root(repo, controller_label="legacy") / "s-1.lock"
    legacy_lock.parent.mkdir(parents=True)
    global_lock.replace(legacy_lock)
    global_ring = pool._ring_state_path(pool._seat_lock_root(repo))
    if global_ring.exists():
        global_ring.unlink()

    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    registry["locks"].pop(pool._lock_registry_key(global_lock), None)
    registry["locks"].pop(
        pool._lock_registry_key(pool._seat_lock_root(repo) / "allocation.lock"),
        None,
    )
    registry_path.write_text(json.dumps(registry))

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == pool.repository_worktree_root(repo) / "s-1"
        assert legacy_path.is_dir()
        assert _git(legacy_path, "branch", "--show-current") == "worktree/old"


def test_unregistered_terminal_legacy_ring_lock_is_reused_when_pool_is_full(
    holder, monkeypatch
):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    repo, path, _row = holder
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    legacy_path = repo / "worktrees" / "legacy" / "s-1"
    legacy_path.parent.mkdir(parents=True)
    _git(repo, "worktree", "move", str(path), str(legacy_path))
    legacy_lock = pool._seat_lock_root(repo, controller_label="legacy") / "s-1.lock"
    legacy_lock.parent.mkdir(parents=True)
    global_lock.replace(legacy_lock)
    global_ring = pool._ring_state_path(pool._seat_lock_root(repo))
    global_slot = pool.repository_worktree_root(repo) / "s-1"
    assert global_ring.is_file()
    assert pool._read_ring_hwm(pool._seat_lock_root(repo)) == 1
    assert not global_slot.exists()

    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    registry["locks"].pop(pool._lock_registry_key(global_lock), None)
    registry["locks"].pop(
        pool._lock_registry_key(pool._seat_lock_root(repo) / "allocation.lock"),
        None,
    )
    registry_path.write_text(json.dumps(registry))

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == legacy_path
    assert not global_slot.exists()
    assert not global_lock.exists()
    assert pool._read_ring_hwm(pool._seat_lock_root(repo)) == 1


@pytest.mark.parametrize("metadata", ["live", "empty", "missing"])
def test_unregistered_missing_checkout_requires_holder_evidence(
    holder, monkeypatch, metadata
):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo, path, row = holder
    global_lock = pool.worktree_lock_path_for_path(repo, path)
    _git(repo, "worktree", "remove", "--force", str(path))
    registry_path = pool._lock_registry_path(pool._git_common_dir(repo))
    registry = json.loads(registry_path.read_text())
    registry["locks"].pop(pool._lock_registry_key(global_lock), None)
    registry["locks"].pop(
        pool._lock_registry_key(pool._seat_lock_root(repo) / "allocation.lock"),
        None,
    )
    registry_path.write_text(json.dumps(registry))
    if metadata == "live":
        row["state"] = "running"
        monkeypatch.setattr(
            pool.goalflight_compat,
            "process_identity_matches",
            lambda pid, token: True,
        )
    else:
        if metadata == "empty":
            global_lock.write_text("", encoding="utf-8")
        else:
            global_lock.unlink()

    # The missing admin registration stays as a barrier for s-1, but does not
    # make the entire pool dirty or prevent allocation of s-2.
    stale_lock = (
        pool._git_common_dir(repo) / "worktrees" / path.name / pool.OCCUPANCY_LOCK_NAME
    )
    report = pool._repo_clean_report(repo)
    registry = pool._read_lock_registry(pool._git_common_dir(repo))
    assert report.clean
    assert pool._lock_registry_key(stale_lock) in registry["locks"]
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == repo / "worktrees" / "s-2"


def test_unreadable_present_checkout_is_unknown_for_holder_validation(holder, monkeypatch):
    repo, path, row = holder
    _git(path, "checkout", "-q", "-b", "worktree/live")
    records = {
        "old": row,
        "live": {
            "dispatch_id": "live",
            "state": "running",
            "worker_pid": 45678,
            "worker_identity": {"pid": 45678, "start_token": "live-token"},
        },
    }
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: token == "live-token",
    )

    parent = path.parent
    parent.chmod(0)
    try:
        try:
            os.stat(path)
        except PermissionError:
            pass
        else:
            pytest.skip("filesystem does not enforce mode 000 on parent traversal")
        with pytest.raises(pool.WorktreeSeatUnavailable, match="could not be inspected"):
            pool._validate_holder(path, "old")
    finally:
        parent.chmod(0o755)


def test_ignored_listing_is_scoped_to_each_candidate_seat(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo = _make_repo(tmp_path)
    bad = pool.acquire_worktree_seat(repo, "bad")
    good = pool.acquire_worktree_seat(repo, "good")
    bad_path = bad.path
    good_path = good.path
    bad.release()
    good.release()

    (bad_path / ".gitignore").write_text("build/\n")
    _git(bad_path, "add", ".gitignore")
    _git(bad_path, "commit", "-m", "add ignored seat fixture")
    _git(repo, "merge", "--ff-only", "worktree/bad")
    target = repo / "build" / "x"
    target.parent.mkdir()
    target.write_text("target\n")
    _git(repo, "add", "-f", "build/x")
    _git(repo, "commit", "-m", "add ignored seat target")
    collision = bad_path / "build"
    collision.mkdir()
    (collision / "x").write_text("must survive\n")

    ignored_listing_cwds = []
    real_git_nul = pool._git_nul

    def record_ignored_listing(cwd, *args, **kwargs):
        if args[:1] == ("ls-files",) and "--ignored" in args:
            ignored_listing_cwds.append(Path(cwd).resolve())
        return real_git_nul(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git_nul", record_ignored_listing)
    records = {
        ident: {
            "dispatch_id": ident,
            "state": "complete",
            "worker_pid": 34567,
            "worker_identity": {"pid": 34567, "start_token": f"{ident}-token"},
        }
        for ident in ("bad", "good")
    }
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: False,
    )

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == bad_path
    assert ignored_listing_cwds == [bad_path.resolve()]
    assert (
        _seat_payload_stash(bad_path, "bad") / "payload" / "build" / "x"
    ).read_text() == "must survive\n"


@pytest.mark.parametrize("flag", ["--assume-unchanged", "--skip-worktree"])
@pytest.mark.parametrize("missing", [False, True])
def test_hidden_index_edit_retains_seat(holder, flag, missing):
    repo, path, row = holder
    tracked = path / "tracked.txt"
    tracked.write_text("hidden bytes\n")
    _git(path, "update-index", flag, "tracked.txt")
    if missing:
        tracked.unlink()

    with pytest.raises(pool.WorktreeSeatResetRefused, match="hidden index entry"):
        pool.acquire_worktree_seat(repo, "next")
    if missing:
        assert not tracked.exists()
    else:
        assert tracked.read_text() == "hidden bytes\n"


def test_newline_filename_is_quarantined(holder):
    repo, path, row = holder
    filename = "line\nname.txt"
    path.joinpath(filename).write_text("base newline\n")
    _git(path, "add", filename)
    _git(path, "commit", "-m", "track newline filename")
    path.joinpath(filename).write_text("changed newline\n")

    with pool.acquire_worktree_seat(repo, "next"):
        refs = _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/old/dirty-*",
        ).splitlines()
        assert len(refs) == 1
        names = set(
            _git(repo, "ls-tree", "-r", "-z", "--name-only", refs[0]).split("\0")
        )
        assert filename in names
    assert not path.joinpath(filename).exists()


@pytest.mark.parametrize("operation", ["delete", "rename"])
def test_quarantine_tree_check_accepts_deleted_and_renamed_paths(holder, operation):
    repo, path, row = holder
    if operation == "delete":
        _git(path, "rm", "tracked.txt")
    else:
        _git(path, "mv", "tracked.txt", "renamed.txt")

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert (path / "tracked.txt").read_text() == "base\n"
    assert not (path / "renamed.txt").exists()


def test_quarantine_refuses_worktree_encoding(holder):
    repo, path, row = holder
    (path / ".gitattributes").write_text("encoded.txt working-tree-encoding=UTF-16LE-BOM\n")
    _git(path, "add", ".gitattributes")
    _git(path, "commit", "-m", "add working tree encoding")
    encoded = path / "encoded.txt"
    encoded.write_bytes(b"\xff\xfe" + "before\n".encode("utf-16le"))
    _git(path, "add", "encoded.txt")
    _git(path, "commit", "-m", "track encoded file")
    encoded.write_bytes(b"\xff\xfe" + "secret\n".encode("utf-16le"))

    with pytest.raises(pool.WorktreeSeatResetRefused, match="working-tree-encoding"):
        pool.acquire_worktree_seat(repo, "next")
    assert encoded.read_bytes() == b"\xff\xfe" + "secret\n".encode("utf-16le")


def test_quarantine_refuses_dirty_eol_conversion(holder):
    repo, path, row = holder
    eol = path / "eol.txt"
    eol.write_bytes(b"before\n")
    (path / ".gitattributes").write_text("eol.txt eol=lf\n")
    _git(path, "add", ".gitattributes", "eol.txt")
    _git(path, "commit", "-m", "add eol attribute")
    eol.write_bytes(b"secret\r\n")

    with pytest.raises(pool.WorktreeSeatResetRefused, match="active eol"):
        pool.acquire_worktree_seat(repo, "next")
    assert eol.read_bytes() == b"secret\r\n"


def test_dirty_submodule_retains_seat(holder, tmp_path):
    repo, path, row = holder
    subrepo = tmp_path / "subrepo"
    _git(tmp_path, "init", str(subrepo))
    _git(subrepo, "config", "user.email", "goalflight-test@example.invalid")
    _git(subrepo, "config", "user.name", "Goal Flight Test")
    (subrepo / "tracked.txt").write_text("submodule\n")
    _git(subrepo, "add", "tracked.txt")
    _git(subrepo, "commit", "-m", "submodule base")
    _git(
        path,
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        str(subrepo),
        "modules/sub",
    )
    _git(path, "commit", "-m", "add submodule")
    _git(path, "config", "submodule.recurse", "true")
    (path / "modules" / "sub" / "local.txt").write_text("local\n")

    with pytest.raises(pool.WorktreeSeatResetRefused, match="dirty submodule"):
        pool.acquire_worktree_seat(repo, "next")
    assert (path / "modules" / "sub" / "local.txt").read_text() == "local\n"


def test_quarantine_refuses_clean_filter_bytes(holder):
    repo, path, row = holder
    payload = path / "note.dat"
    payload.write_text("secret-bytes\n")
    (path / ".gitattributes").write_text("*.dat filter=pointer\n")
    _git(path, "config", "filter.pointer.clean", "printf POINTER")
    _git(path, "config", "filter.pointer.smudge", "cat")
    _git(path, "config", "filter.pointer.required", "true")
    _git(path, "add", ".gitattributes", "note.dat")
    _git(path, "commit", "-m", "track filtered note")
    assert _git(path, "status", "--porcelain=v1", "--untracked-files=all") == ""
    with pytest.raises(pool.WorktreeSeatResetRefused, match="active filter"):
        pool.acquire_worktree_seat(repo, "next")
    assert payload.read_text() == "secret-bytes\n"
    assert _git(path, "branch", "--show-current") == "worktree/old"


def _add_clean_lfs_file(
    path: Path, tmp_path: Path, filename: str, payload_bytes: bytes
) -> Path:
    payload_oid = hashlib.sha256(payload_bytes).hexdigest()
    clean_filter = tmp_path / "lfs-clean.py"
    clean_filter.write_text(
        "import hashlib, sys\n"
        "data = sys.stdin.buffer.read()\n"
        "oid = hashlib.sha256(data).hexdigest()\n"
        "sys.stdout.write(f'version https://git-lfs.github.com/spec/v1\\n"
        "oid sha256:{oid}\\nsize {len(data)}\\n')\n",
        encoding="utf-8",
    )
    smudge_filter = tmp_path / "lfs-smudge.py"
    smudge_filter.write_text(
        "import sys\n"
        "sys.stdin.buffer.read()\n"
        "sys.stdout.buffer.write(b'smudged bytes\\n')\n",
        encoding="utf-8",
    )
    (path / ".gitattributes").write_text("*.dat filter=lfs\n")
    _git(path, "config", "filter.lfs.clean", f"{sys.executable} {clean_filter}")
    _git(path, "config", "filter.lfs.smudge", f"{sys.executable} {smudge_filter}")
    _git(path, "config", "filter.lfs.required", "true")
    (path / filename).write_bytes(payload_bytes)
    _git(path, "add", ".gitattributes", filename)
    _git(path, "commit", "-m", "track filtered file")
    common = Path(_git(path, "rev-parse", "--git-common-dir"))
    if not common.is_absolute():
        common = (path / common).resolve()
    lfs_object = common / "lfs" / "objects" / payload_oid[:2] / payload_oid[2:4] / payload_oid
    lfs_object.parent.mkdir(parents=True)
    lfs_object.write_bytes(payload_bytes)
    return lfs_object


@pytest.mark.parametrize("object_state", ["valid", "missing", "empty", "wrong"])
def test_smudged_clean_filter_seat_is_reusable(holder, tmp_path, object_state):
    repo, path, row = holder
    lfs_object = _add_clean_lfs_file(
        path, tmp_path, "valuable.dat", b"smudged bytes\n"
    )
    assert _git(path, "status", "--porcelain=v1", "--untracked-files=all") == ""
    if object_state == "missing":
        lfs_object.unlink()
    elif object_state == "empty":
        lfs_object.write_bytes(b"")
    elif object_state == "wrong":
        lfs_object.write_bytes(b"corrupt bytes\n")

    if object_state == "valid":
        with pool.acquire_worktree_seat(repo, "next") as lease:
            assert lease.path == path
            assert lfs_object.read_bytes() == b"smudged bytes\n"
    else:
        with pytest.raises(pool.WorktreeSeatResetRefused, match="LFS object"):
            pool.acquire_worktree_seat(repo, "next")
        assert _git(path, "branch", "--show-current") == "worktree/old"
        assert _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/old",
            "refs/heads/goalflight/quarantine",
        ) == ""


def test_lfs_worktree_bytes_must_match_pointer(holder, tmp_path):
    repo, path, row = holder
    payload = b"pointer bytes\n"
    payload_oid = hashlib.sha256(payload).hexdigest()
    _add_clean_lfs_file(path, tmp_path, "valuable.dat", payload)
    clean_filter = tmp_path / "lfs-clean.py"
    clean_filter.write_text(
        "import sys\n"
        "sys.stdin.buffer.read()\n"
        "sys.stdout.write('version https://git-lfs.github.com/spec/v1\\n"
        f"oid sha256:{payload_oid}\\nsize {len(payload)}\\n')\n",
        encoding="utf-8",
    )
    (path / "valuable.dat").write_bytes(b"wrong bytes!!\n")
    _git(path, "add", "valuable.dat")
    assert _git(path, "status", "--porcelain=v1", "--untracked-files=all") == ""

    with pytest.raises(pool.WorktreeSeatResetRefused, match="LFS object"):
        pool.acquire_worktree_seat(repo, "next")
    assert (path / "valuable.dat").read_bytes() == b"wrong bytes!!\n"
    assert _git(path, "branch", "--show-current") == "worktree/old"


def test_clean_submodule_with_lfs_reuses_seat(holder, tmp_path):
    repo, path, row = holder
    subrepo = tmp_path / "subrepo"
    _git(tmp_path, "init", str(subrepo))
    _git(subrepo, "config", "user.email", "goalflight-test@example.invalid")
    _git(subrepo, "config", "user.name", "Goal Flight Test")
    (subrepo / "tracked.txt").write_text("submodule\n")
    _git(subrepo, "add", "tracked.txt")
    _git(subrepo, "commit", "-m", "submodule base")
    _git(
        repo,
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        str(subrepo),
        "modules/sub",
    )
    _git(repo, "commit", "-m", "add target submodule")
    _git(
        path,
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        str(subrepo),
        "modules/sub",
    )
    _git(path, "commit", "-m", "add clean submodule")
    lfs_object = _add_clean_lfs_file(
        path, tmp_path, "valuable.dat", b"submodule lfs\n"
    )
    assert _git(path, "status", "--porcelain=v1", "--untracked-files=all") == ""

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
        assert lfs_object.read_bytes() == b"submodule lfs\n"


def test_nested_untracked_repository_is_stashed_and_candidate_reused(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo = _make_repo(tmp_path)
    bad = pool.acquire_worktree_seat(repo, "bad")
    good = pool.acquire_worktree_seat(repo, "good")
    nested = bad.path / "nested"
    nested.mkdir()
    _git(nested, "init")
    bad_path = bad.path
    good_path = good.path
    bad.release()
    good.release()

    records = {
        ident: {
            "dispatch_id": ident,
            "state": "complete",
            "worker_pid": 34567,
            "worker_identity": {"pid": 34567, "start_token": f"{ident}-token"},
        }
        for ident in ("bad", "good")
    }
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: False,
    )

    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == bad_path
    stashed_nested = _seat_payload_stash(bad_path, "bad") / "payload" / "nested"
    assert (stashed_nested / ".git").is_dir()
    assert not nested.exists()
    assert bad_path != good_path


def test_checkout_failure_skips_candidate_and_reuses_next(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    repo = _make_repo(tmp_path)
    bad = pool.acquire_worktree_seat(repo, "bad")
    good = pool.acquire_worktree_seat(repo, "good")
    bad_path = bad.path
    good_path = good.path
    bad.release()
    good.release()
    records = {
        ident: {
            "dispatch_id": ident,
            "state": "complete",
            "worker_pid": 34567,
            "worker_identity": {"pid": 34567, "start_token": f"{ident}-token"},
        }
        for ident in ("bad", "good")
    }
    monkeypatch.setattr(ledger, "read_record", lambda ident: records.get(ident))
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: False,
    )
    original = pool._prepare_seat_checkout

    def fail_bad_checkout(worktree_path, **kwargs):
        if worktree_path == bad_path:
            raise pool.WorktreeSeatError("injected checkout failure")
        return original(worktree_path, **kwargs)

    monkeypatch.setattr(pool, "_prepare_seat_checkout", fail_bad_checkout)
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == good_path


def test_quarantine_refuses_separate_staged_and_working_versions(holder):
    repo, path, row = holder
    (path / "tracked.txt").write_text("staged\n")
    _git(path, "add", "tracked.txt")
    (path / "tracked.txt").write_text("working\n")
    with pytest.raises(pool.WorktreeSeatResetRefused, match="separate staged"):
        pool.acquire_worktree_seat(repo, "next")
    assert _git(path, "branch", "--show-current") == "worktree/old"
    assert _git(path, "diff", "--cached")
    assert (path / "tracked.txt").read_text() == "working\n"


def test_terminal_explicit_prelaunch_failure_reclaims_without_identity(holder):
    repo, path, row = holder
    row.pop("worker_pid")
    row.pop("worker_identity")
    row["prelaunch_failure"] = True
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path


def test_terminal_missing_identity_without_prelaunch_proof_is_retained(holder):
    repo, path, row = holder
    row.pop("worker_pid")
    row.pop("worker_identity")
    with pytest.raises(pool.WorktreeSeatUnavailable):
        pool.acquire_worktree_seat(repo, "next")


@pytest.mark.parametrize("wait", [0.05, 0])
def test_allocation_lock_wait_honors_deadline(holder, wait):
    repo, path, row = holder
    lock_path = pool._seat_lock_root(repo) / "allocation.lock"
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        started = time.monotonic()
        with pytest.raises(pool.WorktreeSeatUnavailable, match="allocation lock"):
            pool.acquire_worktree_seat(
                repo,
                "next",
                capacity_deadline=started + wait if wait else 0,
            )
        assert time.monotonic() - started < 1.0
    finally:
        lock_file.close()
def test_message_uses_worker_and_ledger_owner(holder, monkeypatch):
    repo, path, row = holder
    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", lambda pid, token: True)
    row["wrapper_pid"] = 45678
    message = pool._busy_worktree_message(repo, 1, [(str(path), {"dispatch_id": "old", "pid": 123})])
    assert "controller=owner" in message
    assert "state=complete" in message
    assert "worker_pid=34567" in message
    assert "wrapper_pid=45678" in message
    assert "pid=123" not in message


def test_local_config_cap_overrides_env(tmp_path, monkeypatch):
    config = tmp_path / "capacity.json"
    config.write_text(json.dumps({"worktrees_per_repo": 20}))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(config))
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    assert pool.configured_worktree_seats() == 20
    config.write_text("{}")
    assert pool.configured_worktree_seats() == 2
    monkeypatch.delenv("GOALFLIGHT_WORKTREES_PER_REPO")
    monkeypatch.delenv("GOALFLIGHT_WORKTREE_SEATS", raising=False)
    assert pool.configured_worktree_seats() == 15


@pytest.mark.parametrize("value", [0, -1, True, 2.5, "2"])
def test_invalid_local_config_cap_fails_loudly(tmp_path, monkeypatch, value):
    config = tmp_path / "capacity.json"
    config.write_text(json.dumps({"worktrees_per_repo": value}))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(config))
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    with pytest.raises(pool.WorktreeSeatError, match="worktrees_per_repo"):
        pool.configured_worktree_seats()


def test_unparseable_local_config_cap_fails_loudly(tmp_path, monkeypatch):
    config = tmp_path / "capacity.json"
    config.write_text("not json")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(config))
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    with pytest.raises(pool.WorktreeSeatError, match="invalid JSON"):
        pool.configured_worktree_seats()


def test_seat_wait_retries_without_terminal_record(tmp_path, monkeypatch):
    project_root = tmp_path / "project"
    worker_cwd = tmp_path / "worker"
    project_root.mkdir()
    worker_cwd.mkdir()
    args = SimpleNamespace(
        capacity_wait_s=10,
        project_root=str(project_root),
        cwd=str(worker_cwd),
    )
    lease = object()
    bind = Mock(side_effect=[pool.WorktreeSeatUnavailable("full"), lease])
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", bind)
    monkeypatch.setattr(dispatch.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(dispatch, "_prepare_attempt_worktree_occupancy", lambda args: None)
    assert dispatch._admit_dispatch_worktree(args) is lease
    assert bind.call_count == 2


def test_retained_seat_wait_retries_without_terminal_record(tmp_path, monkeypatch):
    project_root = tmp_path / "project"
    worker_cwd = tmp_path / "worker"
    project_root.mkdir()
    worker_cwd.mkdir()
    args = SimpleNamespace(
        capacity_wait_s=10,
        project_root=str(project_root),
        cwd=str(worker_cwd),
    )
    lease = object()
    bind = Mock(
        side_effect=[
            pool.WorktreeSeatResetRefused("all available worktrees would lose work"),
            lease,
        ]
    )
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", bind)
    monkeypatch.setattr(dispatch.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(dispatch, "_prepare_attempt_worktree_occupancy", lambda args: None)
    assert dispatch._admit_dispatch_worktree(args) is lease
    assert bind.call_count == 2


def test_seat_wait_expiry_is_admission_refusal(monkeypatch):
    args = SimpleNamespace(capacity_wait_s=None)
    def refuse(bind_args):
        raise pool.WorktreeSeatUnavailable(str(bind_args._worktree_capacity_deadline))
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", refuse)
    with pytest.raises(pool.WorktreeSeatUnavailable, match="0.0"):
        dispatch._admit_dispatch_worktree(args)
    assert args._worktree_seat_refused


def test_queue_seat_wait_stops_before_remaining_launch_deadline(monkeypatch):
    clock = [10.0]
    sleeps = []
    args = SimpleNamespace(
        capacity_wait_s=120,
        from_queue=True,
        _queue_launch_deadline=15.25,
        _worktree_wait_notified=True,
    )

    def refuse(_args):
        raise pool.WorktreeSeatUnavailable("held")

    def advance(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(dispatch.time, "sleep", advance)
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", refuse)
    monkeypatch.setattr(dispatch, "_prepare_attempt_worktree_occupancy", lambda _args: None)
    with pytest.raises(
        pool.WorktreeSeatUnavailable,
        match="seat busy: queue launch budget exhausted",
    ):
        dispatch._admit_dispatch_worktree(args)
    assert sleeps == pytest.approx([0.25])
    assert args._worktree_seat_refused


def test_queue_pinned_seat_wait_uses_retryable_budget_refusal(monkeypatch):
    clock = [10.0]
    args = SimpleNamespace(
        capacity_wait_s=120,
        from_queue=True,
        _queue_launch_deadline=15.25,
        _worktree_wait_notified=True,
    )

    def refuse(_args):
        raise pool.WorktreeSeatUnavailable("held", flock_held=True)

    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(dispatch.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(dispatch, "_pinned_worktree_seat_name", lambda _args: "s-1")
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", refuse)
    with pytest.raises(
        pool.WorktreeSeatUnavailable,
        match="seat busy: queue launch budget exhausted",
    ) as exc_info:
        dispatch._admit_dispatch_worktree(args)
    assert exc_info.value.flock_held
    assert args._worktree_seat_refused


@pytest.mark.parametrize("queue_deadline", [None, float("nan"), float("inf")])
def test_queue_seat_wait_keeps_requested_budget_without_finite_deadline(
    monkeypatch, queue_deadline
):
    clock = [0.0]
    args = SimpleNamespace(
        capacity_wait_s=110,
        from_queue=True,
        _queue_launch_deadline=queue_deadline,
        _worktree_wait_notified=True,
    )

    def refuse(_args):
        raise pool.WorktreeSeatUnavailable("held")

    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        dispatch.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", refuse)
    monkeypatch.setattr(
        dispatch, "_prepare_attempt_worktree_occupancy", lambda _args: None
    )

    with pytest.raises(
        pool.WorktreeSeatUnavailable, match="seat wait expired after 110s"
    ):
        dispatch._admit_dispatch_worktree(args)
    assert clock[0] == pytest.approx(110.0)


def test_direct_seat_wait_ignores_queue_deadline(monkeypatch):
    clock = [0.0]
    sleeps = []
    args = SimpleNamespace(
        capacity_wait_s=2,
        from_queue=False,
        in_place=True,
        _queue_launch_deadline=0.1,
        _worktree_wait_notified=True,
    )
    lease = object()
    bind = Mock(side_effect=[pool.WorktreeSeatUnavailable("held"), lease])

    def advance(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(dispatch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(dispatch.time, "sleep", advance)
    monkeypatch.setattr(dispatch, "_bind_dispatch_worktree", bind)
    monkeypatch.setattr(dispatch, "_prepare_attempt_worktree_occupancy", lambda _args: None)
    assert dispatch._admit_dispatch_worktree(args) is lease
    assert sleeps == [1.0]


def test_resume_replacement_preserves_seat_wait_deadline(tmp_path, monkeypatch):
    deadline = time.monotonic() + 10
    args = SimpleNamespace(
        dispatch_id="replacement-child",
        cwd=str(tmp_path / "replacement-worker"),
        _worktree_capacity_deadline=deadline,
    )
    (tmp_path / "replacement-worker").mkdir()
    lease = object()
    observed = {}
    monkeypatch.setattr(
        dispatch,
        "_find_dispatch_record",
        lambda _dispatch_id: {"dispatch_id": "replacement-parent"},
    )
    monkeypatch.setattr(
        dispatch,
        "_resume_worktree_branch_spec",
        lambda *_args, **_kwargs: (
            "worktree/replacement-parent",
            "base-sha",
            None,
            None,
        ),
    )
    monkeypatch.setattr(
        dispatch,
        "_resume_recovery_refusal",
        lambda *_args: "recovery refs are available",
    )
    monkeypatch.setattr(pool, "_worktree_checking_out_branch", lambda *_args: None)
    monkeypatch.setattr(
        dispatch, "_controller_ring_label", lambda *_args: "unlabeled"
    )

    def acquire(_project_root, _dispatch_id, **kwargs):
        observed.update(kwargs)
        return lease

    monkeypatch.setattr(pool, "acquire_worktree_seat", acquire)
    assert dispatch._resume_recycled_worktree_in_place(
        args,
        project_root=tmp_path,
        parent_dispatch_id="replacement-parent",
        recovery_refs=["refs/goalflight/keep/replacement-parent/head"],
    ) is lease
    assert observed["capacity_deadline"] == deadline


@pytest.mark.parametrize("value", ["inf", "nan", "-inf"])
def test_capacity_wait_parser_rejects_nonfinite(value, capsys):
    with pytest.raises(SystemExit) as exc_info:
        dispatch._build_launch_parser().parse_args([f"--capacity-wait-s={value}"])
    assert exc_info.value.code == 2
    assert "--capacity-wait-s must be finite" in capsys.readouterr().err


@pytest.mark.parametrize("value", [float("inf"), float("nan")])
def test_admission_rejects_nonfinite_capacity_wait(value):
    with pytest.raises(dispatch.DispatchUsageError, match="must be finite"):
        dispatch._admit_dispatch_worktree(SimpleNamespace(capacity_wait_s=value))


@pytest.mark.parametrize("state", ["failed", "error", "cancelled", "worker_dead", "blocked_capacity", "blocked_task_breadcrumb"])
def test_terminal_dead_states_reuse(holder, state):
    repo, path, row = holder
    row["state"] = state
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path


def test_dead_status_keeps_launch_identity(holder, tmp_path):
    repo, path, row = holder
    status = tmp_path / "status.json"
    status.write_text(json.dumps({"dispatch_id": "old", "state": "complete", "worker_pid": 34567,
                                  "worker_identity": {}, "expected_worker_identity": row["worker_identity"]}))
    row["status_path"] = str(status)
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path


def test_path_lock_prevents_reset(holder):
    repo, path, row = holder
    with pool.try_acquire_worktree_path_lock(path, "other"):
        with pytest.raises(pool.WorktreeSeatUnavailable):
            pool.acquire_worktree_seat(repo, "next")
        assert _git(path, "branch", "--show-current") == "worktree/old"


@pytest.mark.parametrize("wait_s", [None, 0.2])
def test_dispatch_refusal_persists_and_new_id_retries_after_release(
    tmp_path, monkeypatch, wait_s
):
    env = _env(tmp_path, seats=1)
    for key, value in env.items():
        if key.startswith("GOALFLIGHT_"):
            monkeypatch.setenv(key, value)
    repo = _make_repo(tmp_path)
    with pool.acquire_worktree_seat(repo, "held") as holder:
        command = _dispatch_cmd(tmp_path, repo, "waiting", sys.executable, "-c", "raise AssertionError('launched')")
        if wait_s is not None:
            command[command.index("--"):command.index("--")] = ["--capacity-wait-s", str(wait_s)]
        result = subprocess.run(command, cwd=repo, env=env, capture_output=True, text=True, timeout=30)
        assert result.returncode == 2, result.stdout + result.stderr
        diagnostic = (
            "1/1 worktrees busy"
            if wait_s is None
            else "seat wait expired after 0.2s"
        )
        assert diagnostic in result.stderr, result.stderr
        assert result.stderr.count(diagnostic) == 1, result.stderr
        assert "DISPATCH-END" not in result.stdout
        assert "DISPATCH-BLOCKED" not in result.stdout
        refusal = ledger.read_record("waiting")
        assert refusal is not None
        assert refusal["state"] == "failed_worktree"
        assert refusal["terminal_state"] == "error"
        assert refusal["prelaunch_failure"] is True
        assert refusal.get("worker_pid") is None
        assert refusal.get("worker_cwd") is None
        assert not any(
            refusal.get(key)
            for key in ("worktree_id", "worktree_path", "worktree_reclaimed_dispatch_id")
        )
        status = json.loads(Path(refusal["status_path"]).read_text(encoding="utf-8"))
        assert status["state"] == "failed_worktree"
        assert status["terminal_state"] == "error"
        assert status["prelaunch_failure"] is True
        from test_worktree_seat_pool import finish_seat_holder
        finish_seat_holder(holder)
        retry_command = list(command)
        retry_command[retry_command.index("--dispatch-id") + 1] = "waiting-retry"
        for option, path in (
            ("--tail", tmp_path / "waiting-retry.tail"),
            ("--status-json", tmp_path / "waiting-retry.status.json"),
        ):
            retry_command[retry_command.index(option) + 1] = str(path)
        if "--capacity-wait-s" in retry_command:
            retry_command[retry_command.index("--capacity-wait-s") + 1] = "5"
        retried = subprocess.run(retry_command, cwd=repo, env=env, capture_output=True, text=True, timeout=30)
        assert retried.returncode == 0, retried.stdout + retried.stderr
        assert "DISPATCH-LAUNCHED" in retried.stdout
        assert ledger.read_record("waiting")["state"] == "failed_worktree"


def test_missing_holder_record_retains_tree(holder, monkeypatch):
    repo, path, row = holder
    monkeypatch.setattr(ledger, "read_record", lambda ident: None)
    with pytest.raises(pool.WorktreeSeatUnavailable):
        pool.acquire_worktree_seat(repo, "next")
    assert _git(path, "branch", "--show-current") == "worktree/old"


def test_live_resume_holder_retains_old_branch(holder, monkeypatch):
    repo, path, row = holder
    resumed = {**row, "dispatch_id": "resumed", "worker_pid": 67890,
               "worker_identity": {"pid": 67890, "start_token": "live"}}
    pool.worktree_lock_path_for_path(repo, path).write_text(
        json.dumps({"dispatch_id": "resumed"})
    )
    monkeypatch.setattr(ledger, "read_record", lambda ident: resumed if ident == "resumed" else row)
    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", lambda pid, token: pid == 67890)
    with pytest.raises(pool.WorktreeSeatUnavailable):
        pool.acquire_worktree_seat(repo, "next")
    assert _git(path, "branch", "--show-current") == "worktree/old"
    message = pool._busy_worktree_message(repo, 1, [(str(path), {"dispatch_id": "resumed"})])
    assert "lock holder: s-1=resumed" in message
    assert "worker_pid=67890" in message


def test_saved_head_is_never_overwritten(holder):
    repo, path, row = holder
    base = _git(path, "rev-parse", "HEAD")
    _git(path, "update-ref", "refs/goalflight/keep/old/head", base)
    (path / "tracked.txt").write_text("new commit\n")
    _git(path, "commit", "-am", "another commit")
    head = _git(path, "rev-parse", "HEAD")
    with pool.acquire_worktree_seat(repo, "next") as lease:
        assert lease.path == path
    assert base != head
    assert _git(path, "rev-parse", "refs/goalflight/keep/old/head") == base
    head_refs = _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        "refs/goalflight/keep/old/head-*",
    ).splitlines()
    assert len(head_refs) == 1
    assert _git(repo, "rev-parse", head_refs[0]) == head


def test_unique_target_branch_is_pinned_before_reset(holder):
    repo, path, row = holder
    _git(repo, "checkout", "-b", "worktree/new")
    (repo / "tracked.txt").write_text("target-only\n")
    _git(repo, "commit", "-am", "unique target branch")
    target_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "main")

    with pool.acquire_worktree_seat(repo, "new") as lease:
        assert lease.path == path
        assert lease.branch == "worktree/new"
        refs = _git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/new/prior-target-*",
        ).splitlines()
        assert len(refs) == 1
        assert _git(repo, "rev-parse", refs[0]) == target_sha


def test_full_pool_waits_then_launches_same_id(tmp_path, monkeypatch):
    env = _env(tmp_path, seats=1)
    for key, value in env.items():
        if key.startswith("GOALFLIGHT_"):
            monkeypatch.setenv(key, value)
    repo = _make_repo(tmp_path)
    holder = pool.acquire_worktree_seat(repo, "held")
    # This generation is intentionally gone, even though its PID was reused.
    ledger.record_path("held").write_text(json.dumps({"dispatch_id": "held", "state": "complete",
        "worker_pid": os.getpid(), "worker_identity": {"pid": os.getpid(), "start_token": "previous-generation"}}))
    _rewrite_seat_holder_as_dead(repo, holder.path.name, "held")
    marker = tmp_path / "launched"
    command = _dispatch_cmd(tmp_path, repo, "waiting", sys.executable, "-c",
        f"from pathlib import Path; Path({str(marker)!r}).write_text('launched')")
    command[command.index("--"):command.index("--")] = ["--capacity-wait-s", "10"]
    proc = subprocess.Popen(command, cwd=repo, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 10
        while ledger.read_record("waiting") is None and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert proc.poll() is None
        time.sleep(0.2)
        assert not marker.exists()
        assert ledger.read_record("waiting")["state"] == "waiting_capacity"
        holder.release()
        stdout, stderr = proc.communicate(timeout=20)
        assert proc.returncode == 0, stdout + stderr
        assert stdout.count("DISPATCH-LAUNCHED") == 1
        assert "DISPATCH-BLOCKED" not in stdout
        deadline = time.monotonic() + 5
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert marker.exists()
    finally:
        holder.release()
        if proc.poll() is None:
            proc.terminate()
            proc.communicate(timeout=5)


# HOST-ONLY: launches a detached dispatcher; do not run in a worker worktree.
def test_retained_seat_waits_then_launches_same_id(tmp_path, monkeypatch):
    env = _env(tmp_path, seats=1)
    for key, value in env.items():
        if key.startswith("GOALFLIGHT_"):
            monkeypatch.setenv(key, value)
    repo = _make_repo(tmp_path)
    capacity_config = tmp_path / "capacity.local.json"
    config = {"seat_cow_templates": {str(repo): False}}
    capacity_config.write_text(json.dumps(config), encoding="utf-8")
    env["GOALFLIGHT_CAPACITY_CONF"] = str(capacity_config)
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(capacity_config))
    holder = pool.acquire_worktree_seat(repo, "held")
    seat = holder.path
    holder.release()
    ledger.record_path("held").write_text(
        json.dumps(
            {
                "dispatch_id": "held",
                "state": "complete",
                "worker_pid": os.getpid(),
                "worker_identity": {
                    "pid": os.getpid(),
                    "start_token": "previous-generation",
                },
            }
        )
    )
    _rewrite_seat_holder_as_dead(repo, seat.name, "held")

    (seat / ".gitignore").write_text("build/\n")
    _git(seat, "add", ".gitignore")
    _git(seat, "commit", "-m", "ignore retained-seat fixture")
    target = repo / "build" / "x"
    target.parent.mkdir()
    target.write_text("target\n")
    _git(repo, "add", "build/x")
    _git(repo, "commit", "-m", "add retained-seat target")
    collision = seat / "build"
    collision.mkdir()
    (collision / "payload").write_text("must survive until release\n")

    marker = tmp_path / "launched"
    command = _dispatch_cmd(
        tmp_path,
        repo,
        "waiting",
        sys.executable,
        "-c",
        f"from pathlib import Path; Path({str(marker)!r}).write_text('launched')",
    )
    command[command.index("--") : command.index("--")] = ["--capacity-wait-s", "5"]

    def release_collision() -> None:
        (collision / "payload").unlink()
        collision.rmdir()

    proc = subprocess.Popen(
        command,
        cwd=repo,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        waiting = None
        while time.monotonic() < deadline:
            waiting = ledger.read_record("waiting")
            if waiting and waiting.get("state") == "waiting_capacity":
                break
            if proc.poll() is not None:
                stdout, stderr = proc.communicate()
                raise AssertionError(stdout + stderr)
            time.sleep(0.02)
        assert waiting and waiting["state"] == "waiting_capacity"
        assert not marker.exists()
        release_collision()
        stdout, stderr = proc.communicate(timeout=20)
        assert proc.returncode == 0, stdout + stderr
        assert stdout.count("DISPATCH-LAUNCHED") == 1
        assert "DISPATCH-BLOCKED" not in stdout
        assert marker.exists()
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.communicate(timeout=5)


@pytest.mark.parametrize("free_seat", [False, True])
def test_acp_uses_same_seat_wait_and_refusal(tmp_path, monkeypatch, free_seat):
    import goalflight_acp_run as acp
    from test_worktree_dispatch import runner_args, FakeProc, FakeConn, fake_run_prompt
    from test_worktree_seat_pool import record_finished_holder

    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_WAIT_S", "0")
    repo = _make_repo(tmp_path)
    holder = pool.acquire_worktree_seat(repo, "acp-held")
    record_finished_holder("acp-held")
    _rewrite_seat_holder_as_dead(repo, holder.path.name, "acp-held")
    args = runner_args(repo, "acp-waiter", tmp_path / "acp.status.json")
    args.capacity_wait_s = 3 if free_seat else 0.05
    spawned = []

    async def spawn(*_args, **kwargs):
        with kwargs["launch_admission"]():
            proc, conn = FakeProc(), FakeConn()
        await kwargs["on_attempt"](0, proc)
        spawned.append(kwargs)
        return proc, conn

    monkeypatch.setattr(acp, "agent_command", lambda *_args, **kwargs: ("fake-agent", []))
    monkeypatch.setattr(acp, "validate_acp_dispatch_readiness", lambda *args: None)
    monkeypatch.setattr(acp, "validate_os_sandbox_request", lambda *args: None)
    monkeypatch.setattr(acp, "preflight_os_sandbox", lambda *args: None)
    monkeypatch.setattr(acp, "cleanup_ghosts", lambda: None)
    monkeypatch.setattr(acp, "spawn_and_handshake_with_retry", spawn)
    monkeypatch.setattr(acp, "run_prompt", fake_run_prompt)
    timer = threading.Timer(0.5, holder.release) if free_seat else None
    if timer:
        timer.start()
    try:
        payload = asyncio.run(acp.run(args))
        if free_seat:
            assert payload["state"] == "complete", payload
            assert len(spawned) == 1
            assert Path(spawned[0]["cwd"]) == holder.path
        else:
            assert not spawned
            assert payload["state"] == "failed_worktree"
            assert "seat wait expired" in payload["error"]
            refusal = ledger.read_record("acp-waiter")
            assert refusal is not None
            assert refusal["state"] == "failed_worktree"
            assert refusal["terminal_state"] == "error"
            assert refusal["prelaunch_failure"] is True
            assert refusal.get("worker_pid") is None
    finally:
        if timer:
            timer.cancel()
            timer.join()
        holder.release()
