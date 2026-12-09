"""Project-root resolution caches git answers briefly, never across a changed checkout.

Long-lived supervisors resolved the project root on every tick, and each
resolution forked two `git rev-parse` children (2026-11-15 fleet overload).
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import goalflight_task  # noqa: E402


def _init_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    return path


@pytest.fixture(autouse=True)
def _clear_cache():
    goalflight_task._GIT_ROOT_CACHE.clear()
    yield
    goalflight_task._GIT_ROOT_CACHE.clear()


def _count_git_calls(monkeypatch) -> list[list[str]]:
    calls: list[list[str]] = []
    real = subprocess.check_output

    def spy(argv, *args, **kwargs):
        if argv and argv[0] == "git":
            calls.append(list(argv))
        return real(argv, *args, **kwargs)

    monkeypatch.setattr(goalflight_task.subprocess, "check_output", spy)
    return calls


def test_repeated_resolution_forks_git_once(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "repo")
    calls = _count_git_calls(monkeypatch)
    first = goalflight_task._git_canonical_root(repo)
    for _ in range(20):
        assert goalflight_task._git_canonical_root(repo) == first
    assert first == repo.resolve()
    assert len(calls) == 2  # one --show-toplevel and one --git-common-dir, total


def test_removed_checkout_is_reresolved_not_served_from_cache(tmp_path, monkeypatch):
    repo = _init_repo(tmp_path / "repo")
    assert goalflight_task._git_canonical_root(repo) == repo.resolve()
    shutil.rmtree(repo / ".git")  # the seat becomes hollow
    calls = _count_git_calls(monkeypatch)
    # Resolution must ask git again (and so fail or resolve upward), never reuse the stale root.
    result = goalflight_task._git_canonical_root(repo)
    assert calls, "a hollow checkout must not be answered from the cache"
    assert result != repo.resolve()


def test_failures_are_not_cached(tmp_path, monkeypatch):
    plain = tmp_path / "plain"
    plain.mkdir()
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    assert goalflight_task._git_canonical_root(plain) is None
    assert str(plain) not in goalflight_task._GIT_ROOT_CACHE
