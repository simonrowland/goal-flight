"""Seat clone, warm-seat cap, and mirror pack maintenance."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

import goalflight_remote_ci_node as ci_node


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    for name in (
        "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
    ):
        env.pop(name, None)
    env.update({
        "GIT_AUTHOR_NAME": "Remote CI Test",
        "GIT_AUTHOR_EMAIL": "remote-ci@example.invalid",
        "GIT_COMMITTER_NAME": "Remote CI Test",
        "GIT_COMMITTER_EMAIL": "remote-ci@example.invalid",
    })
    result = subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, env=env,
    )
    if check:
        assert result.returncode == 0, (args, result.stdout, result.stderr)
    return result


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True)
    _git(repo, "init", "--quiet")
    _git(repo, "config", "core.autocrlf", "false")


def _tree_snapshot(root: Path):
    entries = {}
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        for name in tuple(dirnames):
            path = Path(dirpath) / name
            if path.is_symlink():
                dirnames.remove(name)
                entries[path.relative_to(root).as_posix()] = ("symlink", os.readlink(path))
            else:
                entries[path.relative_to(root).as_posix()] = (
                    "dir", path.stat().st_mode & 0o777,
                )
        for name in filenames:
            path = Path(dirpath) / name
            relative = path.relative_to(root).as_posix()
            if path.is_symlink():
                entries[relative] = ("symlink", os.readlink(path))
            else:
                entries[relative] = ("file", path.read_bytes(), path.stat().st_mode & 0o777)
    return entries


def _base_roll_inputs(tmp_path: Path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "unchanged.bin").write_bytes(b"shared payload\n" * 4096)
    (source / "modify.txt").write_text("before\n", encoding="utf-8")
    (source / "delete.txt").write_text("delete me\n", encoding="utf-8")
    (source / "rename-old.txt").write_text("rename me\n", encoding="utf-8")
    (source / "mode.sh").write_text("#!/bin/sh\necho base\n", encoding="utf-8")
    (source / "removed-dir").mkdir()
    (source / "removed-dir" / "nested.txt").write_text("remove dir\n", encoding="utf-8")
    os.symlink("target-before", source / "link")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "base A")
    first_sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "init", "--quiet", "--bare", str(mirror))
    _git(source, "push", "--quiet", str(mirror), f"{first_sha}:refs/heads/source")
    bases = tmp_path / "bases"
    bases.mkdir()
    first_generation = ci_node._build_base_generation(mirror, bases, first_sha, "")
    ci_node._write_current_base(bases, first_sha)

    (source / "modify.txt").write_text("after\n", encoding="utf-8")
    (source / "delete.txt").unlink()
    (source / "removed-dir" / "nested.txt").unlink()
    (source / "rename-old.txt").rename(source / "rename-new.txt")
    (source / "mode.sh").chmod(0o755)
    (source / "added.txt").write_text("new file\n", encoding="utf-8")
    (source / "link").unlink()
    os.symlink("target-after", source / "link")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "base B")
    second_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{second_sha}:refs/heads/source")
    return source, mirror, bases, first_sha, second_sha, first_generation


def _attribute_roll(tmp_path: Path, attributes_before, attributes_after):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_bytes(b"data line\n")
    (source / "unchanged.bin").write_bytes(b"shared payload\n" * 256)
    (source / "nested").mkdir()
    (source / "nested" / "data.txt").write_bytes(b"nested line\n")
    (source / "a file.py").write_bytes(b"quoted path\n")
    for relative, content in attributes_before.items():
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "base attributes")
    first_sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "init", "--quiet", "--bare", str(mirror))
    _git(source, "push", "--quiet", str(mirror), f"{first_sha}:refs/heads/source")
    bases = tmp_path / "bases"
    bases.mkdir()
    first_generation = ci_node._build_base_generation(mirror, bases, first_sha, "")
    ci_node._write_current_base(bases, first_sha)

    for relative, content in attributes_after.items():
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "changed attributes")
    second_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{second_sha}:refs/heads/source")

    changed_checkout_paths = ci_node._changed_base_checkout_paths(
        mirror, first_sha, second_sha, env=None, run=None, deadline=None,
        lock_fd=None,
    )
    rolled = ci_node._build_base_generation(mirror, bases, second_sha, "")
    fresh_bases = tmp_path / "fresh-bases"
    fresh_bases.mkdir()
    fresh = ci_node._build_base_generation(mirror, fresh_bases, second_sha, "")
    return (
        first_sha, first_generation, second_sha, rolled, fresh,
        changed_checkout_paths,
    )


def _bundle(source: Path, run: Path) -> Path:
    bundle = run / "source.bundle"
    _git(source, "bundle", "create", str(bundle), "HEAD")
    return bundle


def _open_seat(managed: Path, lease_id: str, count: int):
    run = managed / "runs" / lease_id
    run.mkdir(parents=True)
    state = {
        "lease_id": lease_id,
        "lease_token": "token-" + lease_id,
        "repo": "goal-flight",
        "state": "running",
    }
    lease_path = run / "lease.json"
    ci_node.write_json(lease_path, state)
    slot, lock = ci_node.lease_slot(
        managed, "goal-flight", count, state, token_index=0,
    )
    assert slot is not None and lock is not None
    state["slot"] = str(slot)
    ci_node.write_json(lease_path, state)
    return run, lease_path, slot, lock


def _prepare(managed, run, lease_path, slot, source, sha) -> bool:
    return ci_node.prepare_slot(
        managed, "goal-flight", slot, sha,
        source_bundle=str(_bundle(source, run)),
        run=run, lease_path=lease_path,
    )


def test_new_seat_is_an_apfs_clone_of_its_base(tmp_path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_bytes(b"payload\n")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "payload")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "1" * 32, 1)
    try:
        assert _prepare(managed, run, lease_path, slot, source, sha)
    finally:
        lock.close()

    seat_file = slot / "data.txt"
    base_file = managed / "repos" / "goal-flight" / "bases" / sha / "data.txt"
    assert ci_node.read_json(lease_path)["seat_checkout_method"] == "apfs-clone"
    assert seat_file.read_bytes() == base_file.read_bytes() == b"payload\n"
    clone_id = ci_node._clone_id(seat_file)
    assert clone_id and clone_id == ci_node._clone_id(base_file)
    assert _git(slot, "status", "--porcelain", "--untracked-files=all").stdout == ""
    assert _git(slot, "diff", "--quiet", "HEAD", check=False).returncode == 0


def test_prepare_slot_clears_only_its_seat_gc_trash(tmp_path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_text("payload\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "payload")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "6" * 32, 2)
    trash = slot / ci_node.GC_TRASH_NAME
    trash.mkdir()
    bytes_per_checkout = ci_node.GC_PASS_MAX_BYTES // 2 + 1
    for index in range(3):
        checkout = trash / f"checkout.old-{index}"
        checkout.mkdir()
        (checkout / "payload").write_text("old checkout\n", encoding="utf-8")
        with (checkout / "sparse.bin").open("wb") as handle:
            handle.truncate(bytes_per_checkout)
    assert sum(
        (trash / f"checkout.old-{index}" / "sparse.bin").stat().st_size
        for index in range(3)
    ) > ci_node.GC_PASS_MAX_BYTES
    outside = tmp_path / "outside"
    outside.write_text("keep\n", encoding="utf-8")
    (trash / "checkout.link").symlink_to(outside)
    other_trash = slot.parent / "s-02" / ci_node.GC_TRASH_NAME
    other_checkout = other_trash / "checkout.keep"
    other_checkout.mkdir(parents=True)
    (other_checkout / "payload").write_text("other seat\n", encoding="utf-8")
    try:
        assert _prepare(managed, run, lease_path, slot, source, sha)
    finally:
        lock.close()

    assert list(trash.iterdir()) == []
    assert outside.read_text(encoding="utf-8") == "keep\n"
    assert (other_checkout / "payload").read_text(encoding="utf-8") == "other seat\n"


def test_gc_trash_delete_error_does_not_fail_seat_preparation(
    tmp_path, monkeypatch, capsys,
):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_text("payload\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "payload")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "7" * 32, 1)
    trash = slot / ci_node.GC_TRASH_NAME
    old_checkout = trash / "checkout.old"
    old_checkout.mkdir(parents=True)
    real_remove = ci_node._remove_setup_tree

    def fail_trash_remove(path, **kwargs):
        if Path(path).parent == trash:
            raise OSError("mock trash removal failure")
        return real_remove(path, **kwargs)

    monkeypatch.setattr(ci_node, "_remove_setup_tree", fail_trash_remove)
    try:
        assert _prepare(managed, run, lease_path, slot, source, sha)
    finally:
        lock.close()

    assert old_checkout.is_dir()
    assert "mock trash removal failure" in capsys.readouterr().err


def test_text_attributes_still_use_a_cow_clone(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _init_repo(source)
    (source / ".gitattributes").write_text("* text eol=lf\n", encoding="utf-8")
    (source / "data.txt").write_bytes(b"same\n")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "text eol")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    calls = []
    real_clone = ci_node._run_cp_clone

    def record_clone(*args, **kwargs):
        calls.append(args[0])
        return real_clone(*args, **kwargs)

    monkeypatch.setattr(ci_node, "_run_cp_clone", record_clone)
    run, lease_path, slot, lock = _open_seat(managed, "1" * 32, 1)
    try:
        assert _prepare(managed, run, lease_path, slot, source, sha)
    finally:
        lock.close()

    assert calls
    assert ci_node.read_json(lease_path)["seat_checkout_method"] == "apfs-clone"
    assert (slot / "data.txt").read_bytes() == b"same\n"
    assert ci_node._clone_id(slot / "data.txt") == ci_node._clone_id(
        managed / "repos" / "goal-flight" / "bases" / sha / "data.txt",
    )
    assert _git(slot, "status", "--porcelain", "--untracked-files=all").stdout == ""


def test_copy_overlays_are_cow_clones(tmp_path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "tracked.txt").write_text("tracked\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "tracked")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    directory_overlay = tmp_path / "overlay-dir"
    directory_overlay.mkdir()
    (directory_overlay / "input.txt").write_text("directory input\n", encoding="utf-8")
    file_overlay = tmp_path / "overlay-file.toml"
    file_overlay.write_text("value = true\n", encoding="utf-8")
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "2" * 32, 1)
    try:
        assert ci_node.prepare_slot(
            managed, "goal-flight", slot, sha,
            source_bundle=str(_bundle(source, run)), run=run, lease_path=lease_path,
            base_overlays=[
                {"kind": "copy", "source": str(directory_overlay),
                 "destination": "docs-private"},
                {"kind": "copy", "source": str(file_overlay),
                 "destination": "engines.local.toml"},
            ],
        )
    finally:
        lock.close()

    cloned_input = slot / "docs-private" / "input.txt"
    cloned_file = slot / "engines.local.toml"
    assert cloned_input.read_text(encoding="utf-8") == "directory input\n"
    assert cloned_file.read_text(encoding="utf-8") == "value = true\n"
    assert ci_node._clone_id(cloned_input) == ci_node._clone_id(
        directory_overlay / "input.txt",
    )
    assert ci_node._clone_id(cloned_file) == ci_node._clone_id(file_overlay)


def test_base_generation_refresh_clone_failure_is_retryable(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "tracked.txt").write_text("tracked\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "tracked")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    mirror = managed / "repos" / "goal-flight" / "mirror.git"
    mirror.parent.mkdir(parents=True)
    _git(tmp_path, "init", "--quiet", "--bare", str(mirror))
    _git(source, "push", "--quiet", str(mirror), f"{sha}:refs/heads/source")
    bases = mirror.parent / "bases"
    bases.mkdir()
    generation = ci_node._build_base_generation(mirror, bases, sha, "")

    def fail_refresh(*_args, **_kwargs):
        raise OSError("mock base clone failure")

    monkeypatch.setattr(ci_node, "_run_clonefile_process", fail_refresh)
    with pytest.raises(ci_node.SeatSetupFailure, match="base generation clone failed"):
        ci_node._build_base_generation(mirror, bases, sha, "", refresh=True)

    assert (generation / "tracked.txt").read_text(encoding="utf-8") == "tracked\n"
    assert not list(bases.glob(f".{sha}.*.tmp"))


def test_base_generation_roll_matches_fresh_checkout(tmp_path, monkeypatch):
    _source, mirror, bases, first_sha, second_sha, first_generation = (
        _base_roll_inputs(tmp_path)
    )
    if sys.platform != "darwin":
        monkeypatch.setattr(
            ci_node, "_run_clonefile_process",
            lambda source, destination, **_kwargs: shutil.copytree(
                source, destination, symlinks=True,
            ),
        )

    rolled = ci_node._build_base_generation(mirror, bases, second_sha, "")
    fresh_bases = tmp_path / "fresh-bases"
    fresh_bases.mkdir()
    fresh = ci_node._build_base_generation(mirror, fresh_bases, second_sha, "")

    assert _tree_snapshot(rolled) == _tree_snapshot(fresh)
    assert (rolled.parent / f".{second_sha}.format").read_text(
        encoding="ascii",
    ) == f"{ci_node.MINT_BASE_FORMAT}\nseed_source={first_sha}\n"
    assert (first_generation.parent / f".{first_sha}.format").read_text(
        encoding="ascii",
    ) == f"{ci_node.MINT_BASE_FORMAT}\nseed_source=fresh\n"
    assert (first_generation / "delete.txt").exists()
    assert not (rolled / "delete.txt").exists()
    assert not (rolled / "removed-dir").exists()


def test_base_generation_roll_shares_unchanged_clone_ids_on_apfs(tmp_path):
    if sys.platform != "darwin":
        pytest.skip("APFS clone ids are available only on macOS")

    _source, mirror, bases, _first_sha, second_sha, first_generation = (
        _base_roll_inputs(tmp_path)
    )
    rolled = ci_node._build_base_generation(mirror, bases, second_sha, "")
    first_id = ci_node._clone_id(first_generation / "unchanged.bin")
    rolled_id = ci_node._clone_id(rolled / "unchanged.bin")
    if first_id is None or rolled_id is None:
        pytest.skip("filesystem does not expose APFS clone ids")
    assert rolled_id == first_id


def test_base_generation_seed_failure_preserves_current_and_parent(
    tmp_path, monkeypatch,
):
    _source, mirror, bases, _first_sha, second_sha, first_generation = (
        _base_roll_inputs(tmp_path)
    )
    current_before = (bases / "current").read_bytes()
    parent_before = _tree_snapshot(first_generation)
    format_before = first_generation.with_name(
        f".{first_generation.name}.format",
    ).read_bytes()

    def fail_seed(*_args, **_kwargs):
        raise OSError("mock base seed failure")

    monkeypatch.setattr(ci_node, "_run_clonefile_process", fail_seed)
    with pytest.raises(ci_node.SeatSetupFailure, match="base generation seed failed"):
        ci_node._build_base_generation(mirror, bases, second_sha, "")

    assert (bases / "current").read_bytes() == current_before
    assert _tree_snapshot(first_generation) == parent_before
    assert first_generation.with_name(
        f".{first_generation.name}.format",
    ).read_bytes() == format_before
    assert not (bases / second_sha).exists()
    assert not list(bases.glob(f".{second_sha}.*.tmp"))


def test_base_generation_check_attr_failure_preserves_current_and_parent(
    tmp_path, monkeypatch,
):
    source, mirror, bases, _first_sha, _second_sha, first_generation = (
        _base_roll_inputs(tmp_path)
    )
    (source / ".gitattributes").write_text("*.txt text eol=crlf\n", encoding="utf-8")
    _git(source, "add", ".gitattributes")
    _git(source, "commit", "--quiet", "-m", "change checkout attributes")
    second_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{second_sha}:refs/heads/source")
    current_before = (bases / "current").read_bytes()
    parent_before = _tree_snapshot(first_generation)
    original_pool_git = ci_node._pool_git

    def fail_check_attr(mirror_arg, args, **kwargs):
        if args and args[0] == "check-attr":
            return SimpleNamespace(
                returncode=1, stdout=b"", stderr=b"mock check-attr failure",
            )
        return original_pool_git(mirror_arg, args, **kwargs)

    monkeypatch.setattr(ci_node, "_pool_git", fail_check_attr)
    with pytest.raises(ci_node.SeatSetupFailure, match="mock check-attr failure"):
        ci_node._build_base_generation(mirror, bases, second_sha, "")

    assert (bases / "current").read_bytes() == current_before
    assert _tree_snapshot(first_generation) == parent_before
    assert not (bases / second_sha).exists()
    assert not list(bases.glob(f".{second_sha}.*.tmp"))


def test_base_generation_roll_respects_checkout_attributes(tmp_path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "nested").mkdir()
    (source / "nested" / "shared.py").write_bytes(b"value = 1\n")
    (source / "root.txt").write_bytes(b"root text\n")
    (source / "shared.txt").write_bytes(b"shared text\n")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "base A")
    first_sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "init", "--quiet", "--bare", str(mirror))
    _git(source, "push", "--quiet", str(mirror), f"{first_sha}:refs/heads/source")
    bases = tmp_path / "bases"
    bases.mkdir()
    first_generation = ci_node._build_base_generation(mirror, bases, first_sha, "")
    ci_node._write_current_base(bases, first_sha)

    # Whitespace attributes affect diffs, not checkout bytes, so this roll
    # should preserve sharing for files covered by the nested attributes file.
    nested_attributes = source / "nested" / ".gitattributes"
    nested_attributes.write_text(
        "*.py whitespace=-blank-at-eol\n", encoding="utf-8",
    )
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "whitespace attributes")
    whitespace_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{whitespace_sha}:refs/heads/source")

    whitespace_generation = ci_node._build_base_generation(
        mirror, bases, whitespace_sha, "",
    )
    assert (whitespace_generation.parent / f".{whitespace_sha}.format").read_text(
        encoding="ascii",
    ) == f"{ci_node.MINT_BASE_FORMAT}\nseed_source={first_sha}\n"
    if sys.platform == "darwin":
        first_id = ci_node._clone_id(first_generation / "nested" / "shared.py")
        whitespace_id = ci_node._clone_id(
            whitespace_generation / "nested" / "shared.py",
        )
        if first_id is not None and whitespace_id is not None:
            assert whitespace_id == first_id
    ci_node._write_current_base(bases, whitespace_sha)

    # EOL conversion changes checkout bytes even for blobs unchanged by Git.
    (source / ".gitattributes").write_text(
        "* text eol=crlf\n", encoding="utf-8",
    )
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "CRLF checkout attributes")
    eol_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{eol_sha}:refs/heads/source")

    rolled = ci_node._build_base_generation(mirror, bases, eol_sha, "")
    fresh_bases = tmp_path / "fresh-bases"
    fresh_bases.mkdir()
    fresh = ci_node._build_base_generation(mirror, fresh_bases, eol_sha, "")

    assert _tree_snapshot(rolled) == _tree_snapshot(fresh)
    assert (rolled / "root.txt").read_bytes() == b"root text\r\n"


@pytest.mark.parametrize(
    ("attributes_before", "attributes_after", "checked_path", "expected_bytes"),
    [
        (
            {".gitattributes": b"* text eol=crlf\n[attr]diff -text\n"},
            {".gitattributes": b"* text eol=crlf\n[attr]diff -text\n*.txt diff\n"},
            "data.txt", b"data line\n",
        ),
        (
            {".gitattributes": b"[attr]whitespace eol=crlf\n"},
            {".gitattributes": b"[attr]whitespace eol=crlf\n*.txt whitespace\n"},
            "data.txt", b"data line\r\n",
        ),
        (
            {".gitattributes": b"*.txt text\n"},
            {".gitattributes": b"*.txt whitespace\reol=crlf\n"},
            "data.txt", b"data line\r\n",
        ),
        (
            {".gitattributes": b"* text eol=crlf\n"},
            {".gitattributes": b"* text eol=crlf\n*.txt binary\n"},
            "data.txt", b"data line\n",
        ),
        (
            {},
            {"nested/.gitattributes": b"*.txt text eol=crlf\n"},
            "nested/data.txt", b"nested line\r\n",
        ),
    ],
    ids=("parent-diff-macro", "parent-whitespace-macro", "bare-cr", "binary", "nested"),
)
def test_base_generation_roll_respects_attribute_macros(
    tmp_path, attributes_before, attributes_after, checked_path, expected_bytes,
):
    (
        _first_sha, first_generation, _second_sha, rolled, fresh,
        changed_paths,
    ) = _attribute_roll(
        tmp_path, attributes_before, attributes_after,
    )

    assert checked_path.encode() in changed_paths
    assert _tree_snapshot(rolled) == _tree_snapshot(fresh)
    assert (rolled / checked_path).read_bytes() == expected_bytes
    if sys.platform == "darwin":
        first_id = ci_node._clone_id(first_generation / "unchanged.bin")
        rolled_id = ci_node._clone_id(rolled / "unchanged.bin")
        if first_id is not None and rolled_id is not None:
            assert rolled_id == first_id


def test_base_generation_roll_keeps_quoted_whitespace_clone(tmp_path):
    (
        first_sha, first_generation, second_sha, rolled, fresh, changed_paths,
    ) = _attribute_roll(
        tmp_path,
        {},
        {".gitattributes": b'"a file.py" whitespace=-blank-at-eol\n'},
    )
    assert _tree_snapshot(rolled) == _tree_snapshot(fresh)
    assert b"a file.py" not in changed_paths
    assert (rolled.parent / f".{second_sha}.format").read_text(
        encoding="ascii",
    ) == f"{ci_node.MINT_BASE_FORMAT}\nseed_source={first_sha}\n"
    if sys.platform == "darwin":
        for relative in ("a file.py", "unchanged.bin"):
            first_id = ci_node._clone_id(first_generation / relative)
            rolled_id = ci_node._clone_id(rolled / relative)
            if first_id is not None and rolled_id is not None:
                assert rolled_id == first_id


def test_changed_job_sha_uses_a_fresh_clone_from_its_generation(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_text("first\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "first")
    first_sha = _git(source, "rev-parse", "HEAD").stdout.strip()

    managed = tmp_path / "managed"
    first_run, lease_path, slot, lock = _open_seat(managed, "1" * 32, 1)
    try:
        assert _prepare(managed, first_run, lease_path, slot, source, first_sha)

        (source / "data.txt").write_text("second\n", encoding="utf-8")
        _git(source, "add", "data.txt")
        _git(source, "commit", "--quiet", "-m", "second")
        second_sha = _git(source, "rev-parse", "HEAD").stdout.strip()
        setup_calls = []
        run_setup = ci_node._run_setup

        def record_setup(argv, **kwargs):
            setup_calls.append([str(value) for value in argv])
            return run_setup(argv, **kwargs)

        monkeypatch.setattr(ci_node, "_run_setup", record_setup)
        assert _prepare(managed, first_run, lease_path, slot, source, second_sha)

        bases = managed / "repos" / "goal-flight" / "bases"
        checkout = slot / "data.txt"
        base_file = bases / second_sha / "data.txt"
        assert base_file.read_text(encoding="utf-8") == "second\n"
        assert checkout.read_text(encoding="utf-8") == "second\n"
        assert ci_node._clone_id(checkout) == ci_node._clone_id(base_file)
        assert not any(
            command[0] == "git" and command[1:3] == ["-C", str(slot)]
            and len(command) > 3 and command[3] in {"checkout", "clean"}
            for command in setup_calls
        )
    finally:
        lock.close()


def test_failed_cp_clone_is_retryable_and_leaves_no_seat(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_text("payload\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "payload")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    run = managed / "runs" / ("3" * 32)
    run.mkdir(parents=True)
    slot = managed / "repos" / "goal-flight" / "seats" / "s-01"

    def fail_clone(_source, destination, **_kwargs):
        partial = Path(destination)
        partial.mkdir()
        (partial / "partial").write_text("incomplete\n", encoding="utf-8")
        raise OSError("mock cp -c failure")

    monkeypatch.setattr(ci_node, "_run_cp_clone", fail_clone)
    with pytest.raises(ci_node.SeatSetupFailure) as raised:
        ci_node.prepare_slot(
            managed, "goal-flight", slot, sha,
            source_bundle=str(_bundle(source, run)), run=run,
        )

    assert raised.value.failure_type == "seat-clone-failed"
    assert not slot.exists()


def test_existing_generation_without_checkout_record_still_clones(tmp_path):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_bytes(b"payload\n")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "payload")
    sha = _git(source, "rev-parse", "HEAD").stdout.strip()
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "4" * 32, 1)
    try:
        assert _prepare(managed, run, lease_path, slot, source, sha)
    finally:
        lock.close()
    assert ci_node.read_json(lease_path)["seat_checkout_method"] == "apfs-clone"

    _second_run, _second_lease, second_slot, second_lock = _open_seat(
        managed, "5" * 32, 2,
    )
    try:
        assert _prepare(managed, _second_run, _second_lease, second_slot, source, sha)
    finally:
        second_lock.close()

    bases = managed / "repos" / "goal-flight" / "bases"
    assert not (bases / f".{sha}.checkout.json").exists()
    assert ci_node.read_json(_second_lease)["seat_checkout_method"] == "apfs-clone"
    assert (second_slot / "data.txt").read_bytes() == b"payload\n"
    assert ci_node._clone_id(second_slot / "data.txt") == ci_node._clone_id(
        bases / sha / "data.txt",
    )
    assert _git(
        second_slot, "status", "--porcelain", "--untracked-files=all",
    ).stdout == ""


def test_snapshot_attribute_mismatch_clones_target_line_endings(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _init_repo(source)
    (source / "data.txt").write_bytes(b"same\n")
    (source / ".gitattributes").write_text("* text eol=lf\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "parent")
    parent = _git(source, "rev-parse", "HEAD").stdout.strip()
    (source / ".gitattributes").write_text("* text eol=crlf\n", encoding="utf-8")
    _git(source, "add", ".gitattributes")
    tree = _git(source, "write-tree").stdout.strip()
    snapshot = _git(
        source, "commit-tree", tree, "-p", parent,
        "-m", "Remote CI worktree snapshot",
    ).stdout.strip()
    _git(source, "update-ref", "HEAD", snapshot)

    calls = []
    real_clone = ci_node._run_cp_clone

    def record_clone(*args, **kwargs):
        calls.append(args[0])
        return real_clone(*args, **kwargs)

    monkeypatch.setattr(ci_node, "_run_cp_clone", record_clone)
    managed = tmp_path / "managed"
    run, lease_path, slot, lock = _open_seat(managed, "3" * 32, 1)
    try:
        assert _prepare(managed, run, lease_path, slot, source, snapshot)
    finally:
        lock.close()

    base_file = managed / "repos" / "goal-flight" / "bases" / snapshot / "data.txt"
    assert calls
    assert ci_node.read_json(lease_path)["seat_checkout_method"] == "apfs-clone"
    assert base_file.read_bytes() == b"same\r\n"
    assert (slot / "data.txt").read_bytes() == b"same\r\n"
    assert ci_node._clone_id(slot / "data.txt") == ci_node._clone_id(base_file)
    assert _git(slot, "status", "--porcelain", "--untracked-files=all").stdout == ""
    assert _git(slot, "rev-parse", "HEAD").stdout.strip() == snapshot


def _base(managed: Path, sha: str) -> Path:
    base = managed / "repos" / "goal-flight" / "bases" / sha
    base.mkdir(parents=True)
    (base / "data.txt").write_text("base\n", encoding="utf-8")
    (base.parent / f".{sha}.format").write_text(
        f"{ci_node.MINT_BASE_FORMAT}\n", encoding="ascii",
    )
    return base


def _warm_seat(managed: Path, index: int, sha: str, minted_at: float) -> Path:
    lease_id = f"{index:032x}"
    run = managed / "runs" / lease_id
    run.mkdir(parents=True)
    (run / "holder.lock").touch()
    slot = managed / "repos" / "goal-flight" / "seats" / f"s-{index:02d}"
    checkout = slot / "checkout"
    git_dir = checkout / ".git"
    git_dir.mkdir(parents=True)
    (git_dir / "HEAD").write_text(sha + "\n", encoding="ascii")
    (checkout / "data.txt").write_text(f"seat {index}\n", encoding="utf-8")
    ci_node.write_json(run / "lease.json", {
        "lease_id": lease_id,
        "repo": "goal-flight",
        "state": "released",
        "slot": str(slot),
        "checkout_basename": "checkout",
    })
    marker = managed / "repos" / "goal-flight" / "slot-meta" / f"s-{index:02d}.json"
    marker.parent.mkdir(parents=True, exist_ok=True)
    ci_node.write_json(
        marker,
        {
            "state": "free",
            "lease_id": lease_id,
            "mint_base_commit": sha,
            "mint_base_format": ci_node.MINT_BASE_FORMAT,
            "seat_minted_at": minted_at,
            "checkout_basename": "checkout",
        },
    )
    return slot


def _gc(managed, monkeypatch):
    monkeypatch.setattr(
        ci_node, "_result_index_summary", lambda _managed, **_kwargs: (set(), {}),
    )
    monkeypatch.setattr(ci_node, "_released_run_is_gc_ready", lambda *_args: True)
    monkeypatch.setattr(ci_node, "_gc_workload_is_dead", lambda *_args, **_kwargs: True)
    return ci_node._gc_released_checkouts(
        managed, "goal-flight", [10**9], time.monotonic() + 30,
        apply=True,
        cwd_guard=SimpleNamespace(intruders=lambda *_args, **_kwargs: []),
    )


def test_gc_retires_released_seats_above_the_default_cap(tmp_path, monkeypatch):
    monkeypatch.delenv(ci_node.WARM_SEAT_CAP_ENV, raising=False)
    managed = tmp_path / "managed"
    sha = "a" * 40
    _base(managed, sha)
    slots = [_warm_seat(managed, index, sha, float(index)) for index in range(1, 4)]
    _gc(managed, monkeypatch)
    assert not (slots[0] / "checkout").exists()
    assert all((slot / "checkout").exists() for slot in slots[1:])


def test_gc_keeps_one_warm_seat_when_the_plain_seat_exceeds_five_gib(
    tmp_path, monkeypatch,
):
    monkeypatch.delenv(ci_node.WARM_SEAT_CAP_ENV, raising=False)
    managed = tmp_path / "managed"
    sha = "b" * 40
    base = _base(managed, sha)
    (base.parent / f".{sha}.plain-bytes").write_text(
        f"{ci_node.LARGE_PLAIN_SEAT_BYTES + 1}\n", encoding="ascii",
    )
    older, newer = (
        _warm_seat(managed, 1, sha, 1.0),
        _warm_seat(managed, 2, sha, 2.0),
    )
    _gc(managed, monkeypatch)
    assert not (older / "checkout").exists()
    assert (newer / "checkout").exists()


def test_gc_honors_a_configured_warm_seat_cap(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    sha = "c" * 40
    _base(managed, sha)
    slots = [_warm_seat(managed, index, sha, float(index)) for index in range(1, 3)]
    monkeypatch.setenv(ci_node.WARM_SEAT_CAP_ENV, "1")
    _gc(managed, monkeypatch)
    assert not (slots[0] / "checkout").exists()
    assert (slots[1] / "checkout").exists()


def test_gc_skips_a_seat_whose_slot_lock_is_held(tmp_path, monkeypatch):
    monkeypatch.delenv(ci_node.WARM_SEAT_CAP_ENV, raising=False)
    managed = tmp_path / "managed"
    sha = "d" * 40
    _base(managed, sha)
    slots = [_warm_seat(managed, index, sha, float(index)) for index in range(1, 4)]
    lock = ci_node.try_lock(
        managed / "repos" / "goal-flight" / "slot-meta" / "s-01.lock",
    )
    assert lock is not None
    try:
        _gc(managed, monkeypatch)
        assert (slots[0] / "checkout").exists()
    finally:
        lock.close()
    _gc(managed, monkeypatch)
    assert not (slots[0] / "checkout").exists()
    assert all((slot / "checkout").exists() for slot in slots[1:])


def test_gc_skips_a_seat_leased_after_it_was_sampled(tmp_path, monkeypatch):
    monkeypatch.delenv(ci_node.WARM_SEAT_CAP_ENV, raising=False)
    managed = tmp_path / "managed"
    sha = "e" * 40
    _base(managed, sha)
    slots = [_warm_seat(managed, index, sha, float(index)) for index in range(1, 4)]
    marker = managed / "repos" / "goal-flight" / "slot-meta" / "s-01.json"
    real_plain = ci_node._plain_seat_bytes

    def lease_during_size(bases, commits, deadline):
        current = ci_node.read_json(marker)
        current["state"] = "leased"
        ci_node.write_json(marker, current)
        return real_plain(bases, commits, deadline)

    monkeypatch.setattr(ci_node, "_plain_seat_bytes", lease_during_size)
    _gc(managed, monkeypatch)
    assert (slots[0] / "checkout").exists()
    assert all((slot / "checkout").exists() for slot in slots[1:])


def test_disappeared_pid_does_not_invalidate_the_process_snapshot(monkeypatch):
    own_pid, gone_pid = os.getpid(), os.getpid() + 1

    class LibprocStub:
        def proc_pidinfo(self, pid, _flavor, _arg, buffer, size):
            if pid == gone_pid:
                ci_node.ctypes.set_errno(ci_node.errno.ESRCH)
                return -1
            info = ci_node.ctypes.cast(
                buffer, ci_node.ctypes.POINTER(ci_node._ProcBsdInfo),
            ).contents
            info.pbi_pid = pid
            info.pbi_ruid = os.getuid()
            info.pbi_comm = b"python"
            info.pbi_name = b"python"
            info.pbi_start_tvsec = 100
            info.pbi_start_tvusec = 0
            return size

    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node, "_all_pids", lambda: [own_pid, gone_pid])
    monkeypatch.setattr(ci_node, "_libproc", lambda: LibprocStub())

    assert ci_node._git_process_snapshot() == [
        (own_pid, ("python", "python"), os.getuid(), 100.0),
    ]


def test_gc_reports_a_pack_count_alarm(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    repo_root = managed / "repos" / "goal-flight"
    repo_root.mkdir(parents=True)
    mirror = ci_node._ensure_mirror(repo_root)
    (repo_root / "pool.lock").touch()
    monkeypatch.setattr(ci_node, "_mirror_pack_count", lambda _mirror: 18)
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(ci_node, "cwd_intruders", lambda _paths, **_kwargs: [])

    rows = ci_node.gc_managed_runs(
        managed, {}, True, deadline=time.monotonic() + 30,
    )

    assert any(
        row.get("class") == "ALARM"
        and row.get("gc_class") == "mirror-packs"
        and row.get("path") == str(mirror)
        and row.get("reason") == "packs=18 threshold=4"
        for row in rows
    )


def test_many_packs_repack_real_git_and_preserve_recent_unreachable_objects(
    tmp_path,
):
    managed = tmp_path / "managed"
    repo_root = managed / "repos" / "goal-flight"
    repo_root.mkdir(parents=True)
    mirror = ci_node._ensure_mirror(repo_root)
    (repo_root / "pool.lock").touch()
    source = tmp_path / "source"
    _init_repo(source)
    (source / "tracked.txt").write_text("reachable\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "reachable")
    commit = _git(source, "rev-parse", "HEAD").stdout.strip()
    _git(source, "push", "--quiet", str(mirror), f"{commit}:refs/heads/keep")

    unreachable = []
    pack_dir = mirror / "objects" / "pack"
    for index in range(5):
        blob = tmp_path / f"unreachable-{index}"
        blob.write_bytes(f"recent unreachable object {index}\n".encode())
        oid = _git(mirror, "hash-object", "-w", str(blob)).stdout.strip()
        packed = subprocess.run(
            ["git", "--git-dir", str(mirror), "pack-objects", str(pack_dir / "pack")],
            input=f"{oid}\n", capture_output=True, text=True,
        )
        assert packed.returncode == 0, (packed.stdout, packed.stderr)
        loose = mirror / "objects" / oid[:2] / oid[2:]
        loose.unlink()
        unreachable.append((oid, loose))

    packs_before = ci_node._mirror_pack_count(mirror)
    assert packs_before > 4
    deadline = time.monotonic() + ci_node.MIRROR_GC_TIMEOUT_SECONDS + 30
    with ci_node._repo_pool_lock(managed, "goal-flight", deadline=deadline) as (
            _locked_root, lock_fd):
        maintenance = ci_node._repo_git_maintenance(
            mirror, lock_fd, env=None, run=None, deadline=deadline,
        )

    assert isinstance(maintenance, str)
    assert ci_node._mirror_pack_count(mirror) <= 4
    for oid, loose in unreachable:
        _git(mirror, "cat-file", "-e", oid)
        assert loose.is_file()

    record = ci_node.read_json(repo_root / ".mirror-maintenance.json")
    assert record["passes"] == 1
    assert record["attempts"] == 1
    assert record["packs_before"] == packs_before
    assert record["packs_after"] <= 4
