"""Warn when a controller CLI is run from outside the deployed skill."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


DEPLOYED_ROOT = Path.home() / ".goal-flight" / "skill"


def warn_if_dev_checkout(*, checkout_root: Path) -> None:
    """Emit one warning for a distinct checkout; diagnostics never block use."""
    # Worker contexts are marked by GOALFLIGHT_DISPATCH_ID and remote-CI runs
    # by GOALFLIGHT_REMOTE_CI_RESIDENT_CWD; neither should emit controller advice.
    if (
        "PYTEST_CURRENT_TEST" in os.environ
        or os.environ.get("GOALFLIGHT_DISPATCH_ID")
        or os.environ.get("GOALFLIGHT_REMOTE_CI_RESIDENT_CWD")
    ):
        return

    checkout = checkout_root.resolve()
    deployed = DEPLOYED_ROOT.resolve()
    if checkout == deployed:
        return

    checkout_sha = _head_sha(checkout)
    deployed_sha = _head_sha(deployed)
    relation = "unknown"
    if checkout_sha != "unknown" and deployed_sha != "unknown":
        relation = _ancestry_relation(deployed, checkout_sha, deployed_sha)
    print(
        f"goal-flight: running {checkout}@{checkout_sha}; deployed is "
        f"~/.goal-flight/skill@{deployed_sha} ({relation}); use the deployed "
        "path for controller work",
        file=sys.stderr,
    )


def _git(root: Path, args: list[str]) -> subprocess.CompletedProcess[str] | None:
    try:
        return subprocess.run(
            ["git", "-C", str(root), *args],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=1,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None


def _head_sha(root: Path) -> str:
    git_path = root / ".git"
    try:
        marker = git_path.read_text().strip() if git_path.is_file() else None
        git_dir = (
            (root / marker[8:]).resolve()
            if marker and marker.startswith("gitdir: ")
            else git_path
        )
        head = (git_dir / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head
        ref = head[5:]
        common_marker = git_dir / "commondir"
        common_dir = (
            (git_dir / common_marker.read_text().strip()).resolve()
            if common_marker.exists()
            else git_dir
        )
        for candidate in (git_dir / ref, common_dir / ref):
            if candidate.is_file():
                return candidate.read_text().strip()
        packed = common_dir / "packed-refs"
        if packed.exists():
            for line in packed.read_text().splitlines():
                fields = line.split()
                if len(fields) == 2 and fields[1] == ref:
                    return fields[0]
    except (OSError, UnicodeError, ValueError):
        pass
    return "unknown"


def _ancestry_relation(deployed: Path, checkout_sha: str, deployed_sha: str) -> str:
    if checkout_sha == deployed_sha:
        return "unknown"
    result = _git(deployed, ["merge-base", checkout_sha, deployed_sha])
    if result is None:
        return "unknown"
    if result.returncode == 1:
        return "diverged"
    if result.returncode != 0:
        return "unknown"
    common = result.stdout.strip()
    if not common:
        return "unknown"
    if common == checkout_sha:
        return "behind"
    if common == deployed_sha:
        return "ahead"
    return "diverged"
