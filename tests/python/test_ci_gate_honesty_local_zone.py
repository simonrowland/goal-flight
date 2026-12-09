"""Absence of the gitignored local-only python test zone is not-applicable.

`tests/python/ext` is untracked by design and is not materialised in git
worktrees. A gate that FAILs because that zone is missing turns "not
applicable" into a determination. When the zone *is* present, nested
collection must still list the local-only module or the honesty check is
lying.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
HONESTY = REPO_ROOT / "tests" / "bash" / "test-ci-gate-honesty.sh"
RUN_SH = REPO_ROOT / "tests" / "run.sh"
EXT_ZONE_REL = Path("tests") / "python" / "ext"
EXT_MODULE_REL = EXT_ZONE_REL / "test_claude_usage.py"
SKIP_REASON_NEEDLE = "gitignored local-only zone, absent from worktrees by construction"

TRACKED_LIST_PATHS = (
    "tests/python/test_ci_mutation_guards.py",
    "tests/python/test_goalflight_gate.py",
    "tests/python/test_script_style_modules.py",
    "tests/js/test_gf_escape.js",
)
EXT_LIST_PATH = EXT_MODULE_REL.as_posix()

RUNNER_FRAGMENTS = HONESTY.with_name("ci-gate-honesty-runner-fragments.txt")
sys.path.insert(0, str(HONESTY.parent))
from ci_gate_honesty_fragments import read_required_fragments


def _runner_stub_fragments(fragment_file: Path = RUNNER_FRAGMENTS) -> str:
    fragments = read_required_fragments(fragment_file)
    return "".join(f"# {fragment}\n" for fragment in fragments)


def _isolated_env(tmp_path: Path) -> dict[str, str]:
    env = os.environ.copy()
    root = tmp_path / "gf-env"
    mapping = {
        "GOALFLIGHT_JOURNAL_DIR": str(root / "journal"),
        "GOALFLIGHT_STATE_DIR": str(root / "state"),
        "GOALFLIGHT_WAKE_LEDGER": str(root / "wake.ledger"),
        "GOALFLIGHT_MESSAGES_DIR": str(root / "messages"),
        "GOALFLIGHT_TASK_STORE": str(root / "tasks"),
        "GOALFLIGHT_TASK_STORE_DIR": str(root / "task-store"),
        "GOALFLIGHT_PIDFILE_DIR": str(root / "pids"),
        "GOAL_FLIGHT_PIDFILE_DIR": str(root / "pids"),
        "GOALFLIGHT_CAPACITY_CONF": os.devnull,
    }
    for key, value in mapping.items():
        if value != os.devnull:
            Path(value).mkdir(parents=True, exist_ok=True)
        env[key] = value
    return env


def _write_gate_stub(
    root: Path,
    listed: tuple[str, ...],
    fragment_text: str | None = None,
) -> None:
    (root / "tests").mkdir(parents=True, exist_ok=True)
    (root / "scripts").mkdir(parents=True, exist_ok=True)
    fragment_file = root / "tests" / "bash" / RUNNER_FRAGMENTS.name
    fragment_file.parent.mkdir(parents=True, exist_ok=True)
    if fragment_text is None:
        shutil.copy2(RUNNER_FRAGMENTS, fragment_file)
    else:
        fragment_file.write_text(fragment_text, encoding="utf-8")
    listed_body = "".join(f"{path}\n" for path in listed)
    (root / "tests" / "run.sh").write_text(
        "#!/usr/bin/env bash\nset -euo pipefail\n"
        + _runner_stub_fragments(fragment_file)
        + 'if [ "${1:-}" = "--list" ]; then\n'
        + "  cat <<'EOF'\n"
        + listed_body
        + "EOF\n"
        + "  exit 0\n"
        + "fi\n"
        + "exit 0\n",
        encoding="utf-8",
    )
    (root / "tests" / "run.sh").chmod(
        (root / "tests" / "run.sh").stat().st_mode | stat.S_IXUSR
    )
    (root / "scripts" / "goalflight_gate.py").write_text(
        "from pathlib import Path\n"
        "DEFAULT_CMD = [str(Path(__file__).resolve().parents[1] / 'tests' / 'run.sh')]\n",
        encoding="utf-8",
    )


def _write_honesty_copy(root: Path) -> Path:
    dest = root / "tests" / "bash" / "test-ci-gate-honesty.sh"
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(HONESTY, dest)
    shutil.copy2(HONESTY.with_name("ci_gate_honesty_fragments.py"), dest.parent)
    return dest


def _make_ext_zone(root: Path) -> None:
    zone = root / EXT_ZONE_REL
    zone.mkdir(parents=True, exist_ok=True)
    (zone / "test_claude_usage.py").write_text(
        "# fixture local-only zone; not the real checkout zone\n",
        encoding="utf-8",
    )


def _run_honesty(
    root: Path,
    tmp_path: Path,
    fragment_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    if fragment_text is not None:
        (root / "tests" / "bash" / RUNNER_FRAGMENTS.name).write_text(
            fragment_text,
            encoding="utf-8",
        )
    script = _write_honesty_copy(root)
    return subprocess.run(
        ["bash", str(script)],
        cwd=root,
        text=True,
        capture_output=True,
        check=False,
        env=_isolated_env(tmp_path),
    )


def test_honesty_rejects_empty_runner_fragment_list(tmp_path: Path) -> None:
    root = tmp_path / "empty-fragments"
    _write_gate_stub(root, TRACKED_LIST_PATHS)
    result = _run_honesty(root, tmp_path, fragment_text="")
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert RUNNER_FRAGMENTS.name in combined
    assert "must contain at least one nonblank fragment" in combined


def test_honesty_rejects_blank_only_runner_fragment_list(tmp_path: Path) -> None:
    root = tmp_path / "blank-fragments"
    _write_gate_stub(root, TRACKED_LIST_PATHS)
    result = _run_honesty(root, tmp_path, fragment_text="\n \t\n\n")
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert RUNNER_FRAGMENTS.name in combined
    assert "must contain at least one nonblank fragment" in combined


def test_honesty_ignores_blank_lines_but_requires_each_runner_fragment(
    tmp_path: Path,
) -> None:
    fragments = RUNNER_FRAGMENTS.read_text(encoding="utf-8").splitlines()
    fragment_text = "\n\t\n".join(fragments)
    missing = fragments[0]
    root = tmp_path / "interspersed-fragments"
    _write_gate_stub(root, TRACKED_LIST_PATHS, fragment_text=fragment_text)

    runner = root / "tests" / "run.sh"
    runner_text = runner.read_text(encoding="utf-8")
    runner.write_text(runner_text.replace(f"# {missing}\n", "", 1), encoding="utf-8")
    runner_text = runner.read_text(encoding="utf-8")
    assert "# \n" not in runner_text
    assert "# \t\n" not in runner_text

    result = _run_honesty(root, tmp_path)
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert f"tests/run.sh lost honest coverage/reporting fragment: {missing}" in combined


def _run_copied_gate(root: Path, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    shutil.copy2(RUN_SH, root / "tests" / "run.sh")
    (root / "tests" / "run.sh").chmod(
        (root / "tests" / "run.sh").stat().st_mode | stat.S_IXUSR
    )
    return subprocess.run(
        ["bash", str(root / "tests" / "run.sh")],
        cwd=root,
        text=True,
        capture_output=True,
        check=False,
        env=_isolated_env(tmp_path),
    )


def test_honesty_skips_when_local_only_zone_is_absent(tmp_path: Path) -> None:
    root = tmp_path / "absent"
    _write_gate_stub(root, TRACKED_LIST_PATHS)
    result = _run_honesty(root, tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert SKIP_REASON_NEEDLE in result.stdout
    assert "omitted tests/python/ext/test_claude_usage.py" not in result.stdout
    assert "CI gate honesty tests passed" in result.stdout


def test_honesty_still_requires_tracked_paths_when_zone_absent(
    tmp_path: Path,
) -> None:
    """Not-applicable for the local-only zone must not skip tracked collection."""
    root = tmp_path / "absent-missing-tracked"
    listed = tuple(path for path in TRACKED_LIST_PATHS if not path.endswith("test_gf_escape.js"))
    _write_gate_stub(root, listed)
    result = _run_honesty(root, tmp_path)
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert "omitted tests/js/test_gf_escape.js" in combined
    assert SKIP_REASON_NEEDLE not in combined


def test_honesty_fails_when_zone_present_but_unlistable(tmp_path: Path) -> None:
    root = tmp_path / "present-unlisted"
    _write_gate_stub(root, TRACKED_LIST_PATHS)
    _make_ext_zone(root)
    result = _run_honesty(root, tmp_path)
    assert result.returncode != 0, result.stdout + result.stderr
    combined = result.stdout + result.stderr
    assert "omitted tests/python/ext/test_claude_usage.py" in combined
    assert SKIP_REASON_NEEDLE not in combined


def test_honesty_still_passes_when_zone_present_and_listed(tmp_path: Path) -> None:
    root = tmp_path / "present-listed"
    _write_gate_stub(root, TRACKED_LIST_PATHS + (EXT_LIST_PATH,))
    _make_ext_zone(root)
    result = _run_honesty(root, tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "CI gate honesty tests passed" in result.stdout
    assert SKIP_REASON_NEEDLE not in result.stdout


def test_run_sh_still_runs_honesty_when_local_only_zone_is_absent(
    tmp_path: Path,
) -> None:
    """Absence of tests/python/ext is N/A inside honesty, not a gate skip.

    Replaces test_run_sh_skips_honesty_when_local_only_zone_is_absent, which
    pinned the over-broad run.sh continue that swallowed tracked-path checks.
    """
    root = tmp_path / "gate-absent"
    bash_dir = root / "tests" / "bash"
    bash_dir.mkdir(parents=True)
    (bash_dir / "test-ci-gate-honesty.sh").write_text(
        "#!/usr/bin/env bash\necho HONESTY-RAN\nexit 1\n",
        encoding="utf-8",
    )
    result = _run_copied_gate(root, tmp_path)
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert "HONESTY-RAN" in combined
    assert "FAIL  tests/bash/test-ci-gate-honesty.sh" in combined
    assert "SKIP  tests/bash/test-ci-gate-honesty.sh" not in combined


def test_run_sh_still_runs_honesty_when_local_only_zone_is_present(
    tmp_path: Path,
) -> None:
    root = tmp_path / "gate-present"
    bash_dir = root / "tests" / "bash"
    bash_dir.mkdir(parents=True)
    (bash_dir / "test-ci-gate-honesty.sh").write_text(
        "#!/usr/bin/env bash\necho HONESTY-RAN\nexit 1\n",
        encoding="utf-8",
    )
    _make_ext_zone(root)
    result = _run_copied_gate(root, tmp_path)
    combined = result.stdout + result.stderr
    assert result.returncode != 0, combined
    assert "HONESTY-RAN" in combined
    assert "FAIL  tests/bash/test-ci-gate-honesty.sh" in combined
    assert "SKIP  tests/bash/test-ci-gate-honesty.sh" not in combined


def test_run_sh_counts_skip_lines_forwarded_from_python_runner(
    tmp_path: Path,
) -> None:
    root = tmp_path / "gate-python-skips"
    (root / "tests" / "bash").mkdir(parents=True)
    python_dir = root / "tests" / "python"
    python_dir.mkdir(parents=True)
    (python_dir / "test_skill_structure.py").write_text(
        "import pytest\n"
        "@pytest.mark.parametrize('module', ['test_skill_structure.py'])\n"
        "def test_isolated_test_module(module): pass\n",
        encoding="utf-8",
    )
    (python_dir / "test_script_style_modules.py").write_text(
        "def test_directory_collection_is_visible_and_clean(): pass\n"
        "def test_direct_script_skip_marker_distinguishes_case_skip(): pass\n"
        "def test_python_runner_executes_nested_local_extension_tests(): pass\n"
        "def test_mixed_case_and_file_skip_evidence_is_a_failure(): pass\n",
        encoding="utf-8",
    )
    (root / "tests" / "run_python.py").write_text(
        "print('SKIP  tests/python/test_skipped_one.py')\n"
        "print('SKIP  tests/python/test_skipped_two.py')\n"
        "raise SystemExit(1)\n",
        encoding="utf-8",
    )

    result = _run_copied_gate(root, tmp_path)
    combined = result.stdout + result.stderr
    skip_lines = re.findall(r"^[ \t]*SKIP  ", combined, re.MULTILINE)
    assert len(skip_lines) == 2, combined
    summary = re.search(r"===== \d+ passed, (\d+) skipped, \d+ failed =====", combined)
    assert summary is not None, combined
    assert int(summary.group(1)) == len(skip_lines), combined
