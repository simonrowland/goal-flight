"""Pytest routing for the repository's mixed Python test styles."""

from __future__ import annotations

import errno
import os
import re
import shlex
import shutil
import subprocess
import time
import warnings
from pathlib import Path

import pytest

from machine_isolation import isolate_goalflight_machine_state_impl
from support import capture_dispatch_sandbox_posture, has_main_driver


TEST_DIR = Path(__file__).resolve().parent
DRIVER_NAME = "test_script_style_modules.py"
ISOLATED_TEST_FILE_ENV = "GOALFLIGHT_ISOLATED_TEST_FILE"
_GOALFLIGHT_LABEL_PREFIX = "com.goalflight."
_launchctl_run = subprocess.run
_launchd_observation_status: bool | None = None
_launchd_unavailable_warning_emitted = False


ISOLATED_TEST_MODULES = tuple(
    (path, has_main_driver(path))
    for path in sorted(TEST_DIR.rglob("test_*.py"))
    if path.name != DRIVER_NAME
)


# The canonical suite executes each Python test file in a fresh process.
# Importing the whole directory into one pytest process leaks module globals,
# monkeypatches, and environment between files. The driver preserves that
# isolation and keeps guarded case_* scripts from becoming zero-test greens.
_isolated_child = os.environ.get(ISOLATED_TEST_FILE_ENV)
collect_ignore = [
    path.relative_to(TEST_DIR).as_posix()
    for path, _direct_script in ISOLATED_TEST_MODULES
    if path.relative_to(TEST_DIR).as_posix() != _isolated_child
]
if _isolated_child:
    collect_ignore.append(DRIVER_NAME)


def pytest_configure(config: pytest.Config) -> None:
    capture_dispatch_sandbox_posture()
    config.addinivalue_line(
        "markers",
        "live_machine_state: do not isolate GOALFLIGHT_* machine paths "
        "(the test's subject is the live default)",
    )


def _launchd_jobs() -> dict[str, int | None] | None:
    """Return project launchd labels, or None when this process cannot observe launchd."""
    global _launchd_observation_status
    if _launchd_observation_status is True:
        return None

    deadline = time.monotonic() + 60
    empty_denials = 0
    while True:
        try:
            listed = _launchctl_run(
                ["launchctl", "list"], capture_output=True, text=True,
            )
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM, errno.ENOENT):
                if _launchd_observation_status is False:
                    raise AssertionError(
                        "launchctl list failed after being observed; cannot verify leak state"
                    ) from exc
                _launchd_observation_status = True
                return None
            listed = None
            empty_denials = 0
        if listed is not None and listed.returncode == 0:
            _launchd_observation_status = False
            jobs = {}
            for line in listed.stdout.splitlines():
                parts = line.split("\t")
                if len(parts) < 3:
                    parts = line.split()
                if len(parts) < 3:
                    continue
                label = parts[-1]
                if not label.startswith(_GOALFLIGHT_LABEL_PREFIX):
                    continue
                jobs[label] = int(parts[0]) if parts[0].isdigit() else None
            return jobs

        if listed is not None:
            output = f"{listed.stdout or ''}\n{listed.stderr or ''}".lower()
            denied = any(phrase in output for phrase in (
                "operation not permitted", "permission denied", "not authorized",
                "not privileged", "not allowed", "sandbox",
            ))
            empty_sandbox_denial = (
                listed.returncode == 1
                and not (listed.stdout or "").strip()
                and not (listed.stderr or "").strip()
            )
            # The sandbox can report rc=1 with empty streams transiently. Require
            # two adjacent failures before caching that launchd is unobservable.
            if empty_sandbox_denial and _launchd_observation_status is None:
                empty_denials += 1
                if empty_denials >= 2:
                    _launchd_observation_status = True
                    return None
            else:
                empty_denials = 0
            if denied:
                if _launchd_observation_status is False:
                    raise AssertionError(
                        "launchctl list failed after being observed; cannot verify leak state"
                    )
                _launchd_observation_status = True
                return None
        if time.monotonic() >= deadline:
            if _launchd_observation_status is False:
                raise AssertionError(
                    "launchctl list failed after being observed; cannot verify leak state"
                )
            _launchd_observation_status = True
            return None
        time.sleep(0.05)


def _launchd_job_paths(label: str) -> tuple[Path, ...] | None:
    """Read a job's program and arguments from launchctl print."""
    for domain in (f"gui/{os.getuid()}", f"user/{os.getuid()}"):
        try:
            printed = _launchctl_run(
                ["launchctl", "print", f"{domain}/{label}"],
                capture_output=True, text=True, timeout=3,
            )
        except OSError:
            continue
        if printed.returncode != 0:
            continue
        paths = []
        in_arguments = False
        for line in printed.stdout.splitlines():
            stripped = line.strip()
            key, separator, value = stripped.partition("=")
            if separator and key.strip() == "program":
                values = shlex.split(value.strip())
                paths.extend(Path(item) for item in values if Path(item).is_absolute())
                continue
            if separator and key.strip() == "arguments":
                in_arguments = True
                value = value.partition("{")[2]
            elif in_arguments:
                value = value if separator and key.strip().isdigit() else stripped
            else:
                continue
            if in_arguments:
                if "}" in value:
                    value, _, _ = value.partition("}")
                    in_arguments = False
                for item in shlex.split(value.strip().rstrip(",")):
                    if Path(item).is_absolute():
                        paths.append(Path(item))
        return tuple(paths)
    return None


def _session_temp_roots(config: pytest.Config) -> tuple[Path, ...]:
    factory = getattr(config, "_tmp_path_factory", None)
    if factory is None:
        return ()
    try:
        root = factory.getbasetemp().resolve()
    except (OSError, ValueError):
        return ()
    registered = getattr(config, "_remote_ci_managed_roots", set())
    return tuple(dict.fromkeys((root, *(Path(item) for item in registered))))


def _path_is_in_session_temp(path: Path, roots: tuple[Path, ...]) -> bool:
    try:
        resolved = path.resolve()
    except OSError:
        resolved = path.absolute()
    return any(resolved.is_relative_to(root) for root in roots)


def _remove_new_temp_jobs(before, after, roots: tuple[Path, ...]):
    """Remove only newly listed jobs with a program or argument under pytest's temp root."""
    import goalflight_remote_ci_node as node

    removed = []
    unclassified = []
    still_present = []
    for label in sorted(after.keys() - before.keys()):
        paths = _launchd_job_paths(label)
        if paths is None or not paths:
            current = _launchd_jobs()
            if current is not None and label not in current:
                continue
            unclassified.append(label)
            continue
        if not any(_path_is_in_session_temp(path, roots) for path in paths):
            continue
        if node._remove_job(label):
            removed.append(label)
        else:
            still_present.append(label)
    return removed, unclassified, still_present


def _remove_dead_capability_probes(jobs) -> None:
    """Remove only orphan probes with a dead embedded PID and exact argv."""
    import goalflight_remote_ci_node as node

    pattern = re.compile(r"com\.goalflight\.capability-probe\.(\d+)\.[0-9a-fA-F]+\Z")
    for label in jobs:
        match = pattern.fullmatch(label)
        if match is None:
            continue
        pid = int(match.group(1))
        try:
            os.kill(pid, 0)
        except OSError as exc:
            if exc.errno != errno.ESRCH:
                continue
        except OverflowError:
            continue
        else:
            continue
        arguments = _launchd_job_arguments(label)
        if arguments == ("/usr/bin/true",):
            node._remove_job(label)


def _launchd_job_arguments(label: str) -> tuple[str, ...] | None:
    """Read the exact argument vector from launchctl print."""
    for domain in (f"gui/{os.getuid()}", f"user/{os.getuid()}"):
        try:
            printed = _launchctl_run(
                ["launchctl", "print", f"{domain}/{label}"],
                capture_output=True, text=True, timeout=3,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if printed.returncode != 0:
            continue
        arguments = []
        in_arguments = False
        for line in printed.stdout.splitlines():
            stripped = line.strip()
            if not in_arguments:
                key, separator, value = stripped.partition("=")
                if not separator or key.strip() != "arguments":
                    continue
                in_arguments = True
                values = value.partition("{")[2]
            else:
                values = stripped
            closed = "}" in values
            values = values.partition("}")[0]
            key, separator, value = values.strip().partition("=")
            if separator and key.strip().isdigit():
                values = value
            try:
                arguments.extend(shlex.split(values.strip().rstrip(",")))
            except ValueError:
                return None
            if closed:
                return tuple(arguments)
        return None
    return None


def _warn_launchd_guard_unavailable() -> None:
    global _launchd_unavailable_warning_emitted
    if _launchd_unavailable_warning_emitted:
        return
    _launchd_unavailable_warning_emitted = True
    warnings.warn(
        "launchd leak assertion skipped: launchctl list is not observable in this session",
        pytest.PytestWarning,
        stacklevel=2,
    )


@pytest.fixture(scope="session", autouse=True)
def launchd_session_guard(request: pytest.FixtureRequest):
    """Snapshot project labels and sweep test-temp jobs left by unguarded tests."""
    before = _launchd_jobs()
    if before is not None:
        _remove_dead_capability_probes(before)
        before = _launchd_jobs()
    roots = _session_temp_roots(request.config)
    state = {"jobs": before, "roots": roots}
    yield state
    if before is None:
        return
    after = _launchd_jobs()
    if after is None:
        _warn_launchd_guard_unavailable()
        return
    roots = _session_temp_roots(request.config)
    removed, unclassified, still_present = _remove_new_temp_jobs(before, after, roots)
    if unclassified or still_present:
        pytest.fail(
            "pytest session left launchd labels unverified or still present: "
            f"unverified={unclassified} still_present={still_present} removed={removed}",
            pytrace=False,
        )


@pytest.fixture(autouse=True)
def launchd_temp_job_guard(
    request: pytest.FixtureRequest,
    launchd_session_guard,
):
    """Remove and fail on new project jobs whose program or wrapper uses pytest temp."""
    explicit_fixtures = {
        fixture_name
        for marker in getattr(request.node, "iter_markers", lambda *_args: ())("usefixtures")
        for fixture_name in marker.args
    }
    if (
        "no_leftover_remote_ci_job" not in getattr(request, "fixturenames", ())
        and "launchd_temp_job_guard" not in explicit_fixtures
    ):
        yield
        return
    session_before = launchd_session_guard["jobs"]
    if session_before is None:
        _warn_launchd_guard_unavailable()
        yield
        return
    before = _launchd_jobs()
    if before is None:
        _warn_launchd_guard_unavailable()
        yield
        return
    yield
    after = _launchd_jobs()
    if after is None:
        _warn_launchd_guard_unavailable()
        return
    roots = _session_temp_roots(request.config)
    protected = dict.fromkeys((*session_before, *before))
    removed, unclassified, still_present = _remove_new_temp_jobs(protected, after, roots)
    if removed or unclassified or still_present:
        raise AssertionError(
            f"{request.node.nodeid} leaked launchd jobs under pytest temp roots: "
            f"removed={removed} unverified={unclassified} still_present={still_present}"
        )


@pytest.fixture(autouse=True)
def isolate_goalflight_machine_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> dict[str, str] | None:
    return isolate_goalflight_machine_state_impl(tmp_path, monkeypatch, request)


@pytest.fixture(autouse=True)
def ample_disk_space_for_launch_tests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disk_usage = shutil.disk_usage

    def report_ample_space(path):
        usage = disk_usage(path)
        return usage._replace(free=max(usage.free, 50_000_000_000))

    monkeypatch.setattr(shutil, "disk_usage", report_ample_space)
    child_python = tmp_path / "goalflight-test-python"
    child_python.mkdir()
    (child_python / "usercustomize.py").write_text(
        "import shutil\n"
        "_disk_usage = shutil.disk_usage\n"
        "def _ample_disk_space(path):\n"
        "    usage = _disk_usage(path)\n"
        "    return usage._replace(free=max(usage.free, 50_000_000_000))\n"
        "shutil.disk_usage = _ample_disk_space\n",
        encoding="utf-8",
    )
    python_path = [str(child_python), os.environ.get("PYTHONPATH", "")]
    monkeypatch.setenv(
        "PYTHONPATH", os.pathsep.join(part for part in python_path if part)
    )


@pytest.fixture(
    params=ISOLATED_TEST_MODULES,
    ids=lambda route: route[0].relative_to(TEST_DIR).as_posix(),
)
def isolated_test_module(request: pytest.FixtureRequest) -> tuple[Path, bool]:
    return request.param


def pytest_report_teststatus(report, config):
    del config
    properties = dict(getattr(report, "user_properties", ()))
    if (
        report.when == "call"
        and report.passed
        and properties.get("goalflight_isolated_outcome") == "flake"
    ):
        return "flake", "f", "FLAKE"
    return None


def pytest_terminal_summary(terminalreporter, exitstatus, config) -> None:
    del exitstatus, config
    flakes = terminalreporter.stats.get("flake", ())
    if not flakes:
        return
    terminalreporter.write_sep("=", "isolated module flakes")
    for report in flakes:
        properties = dict(getattr(report, "user_properties", ()))
        terminalreporter.write_line(
            "FLAKE  "
            f"{properties.get('goalflight_test_id', report.nodeid)} "
            f"initial_exit={properties.get('goalflight_initial_exit', '?')} "
            f"retry_exit={properties.get('goalflight_retry_exit', '?')} "
            f"diagnostic={properties.get('goalflight_initial_diagnostic', '<none>')}"
        )
