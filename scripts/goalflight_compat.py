"""Cross-platform compatibility shim for goal-flight scripts.

Why this exists: the read/plan layer eagerly ``import fcntl`` and calls
``os.getuid()`` / ``os.kill(pid, 0)`` at import time or in liveness probes. All
three break on native Windows (``os.name == "nt"``):

  * ``fcntl`` does not exist on Windows -> ``import`` of the whole status layer
    raises ``ModuleNotFoundError`` before anything runs.
  * ``os.getuid()`` does not exist on Windows -> ``AttributeError`` at import for
    module-level state-dir computations.
  * ``os.kill(pid, 0)`` is NOT a liveness probe on Windows: signal ``0`` collides
    with ``CTRL_C_EVENT``, so CPython routes it to
    ``GenerateConsoleCtrlEvent(CTRL_C_EVENT, pid)`` -> for a normal worker pid it
    RAISES ``OSError`` WinError 87, and for a ``CREATE_NEW_PROCESS_GROUP`` console
    leader it delivers a real Ctrl+C. Used as ``try: os.kill(pid,0)`` it reads
    every pid as dead (false-dead lease release). See
    ``docs-private/research/2026-05-29-windows-CONVERGED-HANDOFF.md`` P0-A.

This module is a drop-in subset of ``fcntl`` (``flock`` + ``LOCK_*``) PLUS the
Windows-safe helpers ``is_windows()`` / ``pid_alive()`` / ``default_state_dir()`` /
``resolve_state_dir()``.
POSIX behavior is preserved byte-for-byte (paths stay under ``/tmp``; ``flock``
delegates to the real ``fcntl``; ``pid_alive`` is the same ``os.kill(pid, 0)``).
The Windows branches use stdlib ``ctypes`` / ``msvcrt`` only -- zero new wheels.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import logging
import math
import os
import re
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

__all__ = [
    "is_windows",
    "is_macos",
    "is_linux",
    "is_wsl",
    "is_wsl_drvfs_path",
    "python_executable",
    "is_test_mode",
    "env_override_warning",
    "allowed_env_override",
    "path_is_under",
    "windows_dispatch_refusal",
    "windows_os_sandbox_refusal",
    "windows_hooks_skip",
    "windows_watcher_skip",
    "wsl_decline_stamp_path",
    "wsl_install_declined",
    "record_wsl_install_declined",
    "probe_wsl",
    "LOCK_EX",
    "LOCK_SH",
    "LOCK_NB",
    "LOCK_UN",
    "flock",
    "pid_liveness",
    "pid_alive",
    "pid_is_zombie",
    "process_argv",
    "darwin_process_snapshot",
    "process_identity_matches",
    "windows_process_identity",
    "kill_pid",
    "default_state_dir",
    "temp_base",
    "nearest_existing_path",
    "safe_dispatch_filename",
    "tokenize_args",
    "installed_skill_root",
    "advertised_skill_root",
    "advertised_script",
]


log = logging.getLogger("goal-flight.compat")

_WSL_WINDOWS_FS_TYPES = {"drvfs", "9p", "v9fs"}


@lru_cache(maxsize=4096)
def safe_dispatch_filename(dispatch_id: str) -> str:
    safe = "".join(ch if ch.isalnum() or ch in "._-" else "-" for ch in dispatch_id)
    if safe != dispatch_id:
        safe = f"{safe}-{hashlib.sha256(dispatch_id.encode()).hexdigest()[:8]}"
    return safe


def tokenize_args(values: Iterable[str]) -> list[str]:
    tokens: list[str] = []
    for value in values:
        if not isinstance(value, str):
            continue
        try:
            tokens.extend(shlex.split(value))
        except ValueError:
            tokens.append(value)
    return tokens


def is_windows() -> bool:
    """True on native Windows (``os.name == "nt"``). NOT true under WSL."""
    return os.name == "nt"


def is_macos() -> bool:
    """True on macOS/Darwin."""
    return sys.platform == "darwin"


def is_linux() -> bool:
    """True on Linux, including WSL."""
    return sys.platform.startswith("linux")


def is_wsl() -> bool | None:
    """Report whether Python is running inside WSL, preserving uncertainty.

    WSL reports as Linux/POSIX to Python, so ``is_windows()`` must stay false
    there. ``False`` means the platform is definitely not Linux/WSL or both
    Linux markers were readable and negative. ``None`` means at least one
    marker could not be read, so a WSL marker may have been hidden.
    """
    if is_windows() or sys.platform != "linux":
        return False
    probe_failed = False
    for marker_path in (Path("/proc/sys/kernel/osrelease"), Path("/proc/version")):
        try:
            text = marker_path.read_text(encoding="utf-8", errors="ignore").lower()
        except OSError:
            probe_failed = True
            continue
        if "microsoft" in text or "wsl" in text:
            return True
    return None if probe_failed else False


def nearest_existing_path(path: Path) -> Path | None:
    current = path.expanduser()
    while True:
        if current.exists():
            return current
        if current.parent == current:
            return None
        current = current.parent


def _nearest_existing_path(path: Path) -> Path | None:
    return nearest_existing_path(path)


def _decode_mountinfo_path(value: str) -> str:
    return (
        value.replace(r"\040", " ")
        .replace(r"\011", "\t")
        .replace(r"\012", "\n")
        .replace(r"\134", "\\")
    )


def _mount_path_matches(target: Path, mount_point: str) -> bool:
    target_text = os.path.normpath(str(target))
    mount_text = os.path.normpath(mount_point)
    if mount_text == os.sep:
        return target_text.startswith(os.sep)
    return target_text == mount_text or target_text.startswith(f"{mount_text}{os.sep}")


def _mountinfo_fstype_from_lines(path: Path, lines: list[str]) -> str | None:
    best_mount = ""
    best_fstype: str | None = None
    for line in lines:
        before, sep, after = line.partition(" - ")
        if not sep:
            continue
        fields = before.split()
        after_fields = after.split()
        if len(fields) < 5 or not after_fields:
            continue
        mount_point = _decode_mountinfo_path(fields[4])
        if not _mount_path_matches(path, mount_point):
            continue
        normalized = os.path.normpath(mount_point)
        if len(normalized) > len(best_mount):
            best_mount = normalized
            best_fstype = after_fields[0].lower()
    return best_fstype


def _mountinfo_fstype_for_path(path: Path) -> str | None:
    try:
        lines = Path("/proc/self/mountinfo").read_text(
            encoding="utf-8", errors="replace"
        ).splitlines()
    except OSError:
        return None
    return _mountinfo_fstype_from_lines(path, lines)


def _findmnt_fstype_for_path(path: Path) -> str | None:
    if shutil.which("findmnt") is None:
        return None
    try:
        proc = subprocess.run(
            ["findmnt", "-T", str(path), "-n", "-o", "FSTYPE"],
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    first = proc.stdout.splitlines()[0].strip().lower() if proc.stdout.splitlines() else ""
    return first or None


def _mount_fstype_for_path(path: Path) -> str | None:
    return _mountinfo_fstype_for_path(path) or _findmnt_fstype_for_path(path)


def is_wsl_drvfs_path(path: str | os.PathLike[str] | None) -> bool | None:
    """Report whether a WSL path is backed by a Windows filesystem mount.

    ``True`` and ``False`` require mount-fstype evidence on Linux. Off Linux,
    DrvFs cannot exist, so the probe returns ``False`` without mountinfo.
    ``None`` means a Linux host whose mount metadata probes could not decide;
    path syntax alone cannot distinguish a DrvFs mount from a real Linux
    filesystem mounted under ``/mnt/<letter>``.
    """
    if path is None:
        return False
    original = Path(path).expanduser()
    nearest = _nearest_existing_path(original)
    target = nearest or original
    try:
        resolved = target.resolve()
    except OSError:
        resolved = target
    fstype = _mount_fstype_for_path(resolved)
    if fstype is not None:
        return fstype.lower() in _WSL_WINDOWS_FS_TYPES
    # DrvFs/9p/v9fs Windows-interop mounts exist only on Linux (WSL). Off
    # Linux this probe is answerable without mountinfo/findmnt: the path is
    # not DrvFs. Returning None here made every Darwin path permanently
    # unknown. Linux without fstype evidence stays None.
    if not is_linux():
        return False
    return None


def python_executable() -> str:
    """Python executable for internal re-invokes, overrideable for launchers."""
    # Env interpreter selectors are accepted-watch per the SC-13 sweep: command
    # source overrides, but outside the source/write/safety-disable predicate.
    return os.environ.get("GOALFLIGHT_PYTHON") or sys.executable


def is_test_mode() -> bool:
    """True only when test-only env hooks may affect runtime behavior."""
    return os.environ.get("GOALFLIGHT_TEST_MODE") == "1"


def env_override_warning(
    env_name: str,
    action: str,
    reason: str,
    *,
    source: str | os.PathLike[str] | None = None,
    extra: dict[str, object] | None = None,
    stream=None,
) -> None:
    """Emit the uniform one-line env override warning/status convention."""
    if stream is None:
        stream = sys.stderr

    def field(key: str, value: object) -> str:
        return f"{key}={shlex.quote(str(value))}"

    parts = [
        "GOALFLIGHT_ENV_OVERRIDE",
        field("env", env_name),
        field("action", action),
        field("reason", reason),
    ]
    if source is not None:
        parts.append(field("source", source))
    for key, value in (extra or {}).items():
        parts.append(field(key, value))
    print(" ".join(parts), file=stream)


def allowed_env_override(
    env_name: str,
    allow_env: str,
    *,
    test_mode: bool = False,
    source: str | os.PathLike[str] | None = None,
    stream=None,
) -> str | None:
    """Return a gated env override value, warning when active or ignored."""
    raw = os.environ.get(env_name)
    if raw is None or raw == "":
        return None
    if test_mode and is_test_mode():
        env_override_warning(
            env_name,
            "active",
            "GOALFLIGHT_TEST_MODE=1",
            source=source or raw,
            stream=stream,
        )
        return raw
    if os.environ.get(allow_env) == "1":
        env_override_warning(
            env_name,
            "active",
            f"{allow_env}=1",
            source=source or raw,
            stream=stream,
        )
        return raw
    reason = "GOALFLIGHT_TEST_MODE_not_1" if test_mode else f"{allow_env}_not_1"
    env_override_warning(
        env_name,
        "ignored",
        reason,
        source=source or raw,
        stream=stream,
    )
    return None


def path_is_under(path: str | os.PathLike[str], roots: list[str | os.PathLike[str]]) -> bool:
    """True when path resolves under one of roots; deny resolution failures.

    Missing paths remain eligible because ``strict=False`` resolves their
    existing prefix. An unavailable resolution is not replaced by a lexical
    comparison: callers use this result as an authorization boundary.
    """
    candidate = Path(path).expanduser()
    try:
        candidate_resolved = candidate.resolve(strict=False)
    except OSError:
        return False
    for root in roots:
        root_path = Path(root).expanduser()
        try:
            root_resolved = root_path.resolve(strict=False)
        except OSError:
            continue
        try:
            candidate_resolved.relative_to(root_resolved)
            return True
        except ValueError:
            continue
    return False


def windows_dispatch_refusal() -> str:
    return (
        "native Windows dispatch is intentionally unsupported: run `wsl --install`, "
        "open an installed distro, and use the WSL install for dispatch. "
        "Native Windows keeps read/plan plus degraded per-pid cleanup only; "
        "there is no native Win32 dispatch port. See "
        "docs/hosts/windows.md#wsl-required-dispatch-baseline."
    )


def windows_os_sandbox_refusal() -> str:
    return (
        "OS sandbox is macOS-only; on Windows you get worktree isolation + "
        "the worker's own --sandbox. Drop --os-sandbox to proceed, or use WSL. "
        "See docs/hosts/windows.md#capability-matrix."
    )


def windows_hooks_skip() -> str:
    return (
        "context-discipline hooks are POSIX/Git-Bash-only and are not installed "
        "on native Windows; context protection is advisory here (see SKILL.md State) "
        "or use WSL. See docs/hosts/windows.md#context-discipline-hooks."
    )


def windows_watcher_skip() -> str:
    return (
        "bash-tail watcher is POSIX/Git-Bash-only and is skipped on native Windows; "
        "use WSL for dispatch watching. See docs/hosts/windows.md#capability-matrix."
    )


def _regular_file_status(path: Path) -> bool | None:
    """Return regular-file status without turning stat failure into absence."""
    try:
        mode = path.stat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError:
        return None
    return stat.S_ISREG(mode)


def wsl_decline_stamp_path(project_root: str | os.PathLike[str]) -> Path:
    """Per-project stamp recording that the operator declined WSL install.

    Init is allowed to ask once, but repeated native-Windows runs should not nag.
    The orchestrator writes this file only after an explicit user-question decline;
    doctor and init read it to decide whether to surface the WSL install prompt
    again.
    """
    return Path(project_root) / "docs-private" / "windows-wsl-install-declined.json"


def wsl_install_declined(project_root: str | os.PathLike[str] | None) -> bool | None:
    """Return decline-stamp state, or ``None`` when stat cannot decide."""
    if project_root is None:
        return False
    return _regular_file_status(wsl_decline_stamp_path(project_root))


def record_wsl_install_declined(
    project_root: str | os.PathLike[str],
    *,
    reason: str = "user_declined_wsl_install",
) -> Path:
    """Write the no-nag WSL decline stamp used by init.

    This helper exists so Windows orchestrators do not invent incompatible stamp
    formats. If writing fails on Windows, check that ``docs-private`` exists and
    that the orchestrator has write permission to the project checkout.
    """
    path = wsl_decline_stamp_path(project_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema": "goalflight.windows_wsl_decline.v1",
        "reason": reason,
        "recorded_at": datetime.now(timezone.utc).isoformat(),
    }
    path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    return path


def _decode_wsl_list_output(raw: bytes | str | None) -> str:
    """Decode ``wsl -l -q`` output from real Windows.

    ``wsl.exe`` often emits UTF-16LE with NUL bytes even when Python expects the
    console code page. If a machine has distros but the probe sees zero, suspect
    this decode/NUL handling before changing the WSL readiness logic.
    """
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw.replace("\x00", "")
    candidates = ("utf-16le", "utf-8-sig", "utf-8")
    if b"\x00" not in raw:
        candidates = ("utf-8-sig", "utf-8", "utf-16le")
    for encoding in candidates:
        try:
            text = raw.decode(encoding)
            return text.replace("\x00", "")
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace").replace("\x00", "")


def _wsl_no_distro_line(line: str) -> bool:
    lower = line.lower()
    if "no installed distributions" in lower:
        return True
    if "windows subsystem for linux" in lower and (
        "no installed" in lower or "has no" in lower
    ):
        return True
    # German Windows output seen in acceptance: do not let localized no-distro
    # prose survive as a fake distro name.
    if (
        "keine" in lower
        and ("distribution" in lower or "verteilung" in lower)
        and ("install" in lower or "installiert" in lower)
    ):
        return True
    if (
        ("no hay" in lower or "ninguna" in lower)
        and "distrib" in lower
        and "instalad" in lower
    ):
        return True
    if "aucune" in lower and "distribution" in lower and "install" in lower:
        return True
    if "ディストリビューション" in lower and (
        "ありません" in lower or "インストール" in lower
    ):
        return True
    return False


def _wsl_guidance_or_no_distro_line(line: str) -> bool:
    lower = line.lower()
    if _wsl_no_distro_line(line):
        return True
    guidance_markers = (
        "distributions can be installed",
        "can be installed",
        "install a distribution",
        "install distributions",
        "wsl --install",
        "wsl.exe --install",
        "microsoft store",
        "https://",
        "http://",
        "aka.ms/",
    )
    return any(marker in lower for marker in guidance_markers)


def _wsl_distro_lines(text: str) -> list[str]:
    lines: list[str] = []
    for raw in text.splitlines():
        line = raw.strip().strip("\ufeff")
        if not line:
            continue
        if _wsl_guidance_or_no_distro_line(line):
            continue
        lines.append(line)
    return lines


def _probe_wsl_default_launch(
    exe: str,
    *,
    runner=subprocess.run,
) -> tuple[bool, dict]:
    sentinel = "__goalflight_wsl_ready__"
    cmd = [exe, "-e", "sh", "-lc", f"printf {sentinel}"]
    try:
        proc = runner(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=8,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, {"launch_error": f"{type(exc).__name__}: {exc}"}
    stdout = _decode_wsl_list_output(getattr(proc, "stdout", b""))
    stderr = _decode_wsl_list_output(getattr(proc, "stderr", b""))
    return (
        getattr(proc, "returncode", 1) == 0 and sentinel in stdout,
        {
            "launch_returncode": getattr(proc, "returncode", None),
            "launch_stdout": stdout.strip()[:1000],
            "launch_stderr": stderr.strip()[:1000],
        },
    )


def probe_wsl(
    project_root: str | os.PathLike[str] | None = None,
    *,
    runner=subprocess.run,
    which=shutil.which,
) -> dict:
    """Probe whether native Windows can hand dispatch to an installed WSL distro.

    Native Windows is allowed to run the control plane, but full worker dispatch
    must run *inside* WSL. ``wsl.exe`` by itself is insufficient: Windows can have
    the feature enabled with zero installed distros, and that state cannot run a
    POSIX worker. If Monday's acceptance box reports ``no_installed_distributions``
    despite Ubuntu being installed, inspect the decoded ``stdout`` / ``stderr``
    fields in doctor JSON for encoding or enterprise-policy output.
    """
    declined = wsl_install_declined(project_root)
    windows = is_windows()
    wsl_state = is_wsl()
    base = {
        "schema": "goalflight.wsl_probe.v1",
        "is_windows": windows,
        "is_wsl": wsl_state,
        "usable": False,
        "present": False,
        "wsl_exe_present": False,
        "wsl_exe": None,
        "distributions": [],
        "declined": declined,
        "decline_stamp": str(wsl_decline_stamp_path(project_root)) if project_root else None,
        "install_command": "wsl --install",
        "requires_admin": True,
        "requires_reboot": True,
    }
    if not windows:
        if wsl_state is None:
            base.update(
                {
                    "state": "platform_probe_unknown",
                    "reason": "WSL marker files could not be read",
                }
            )
            return base
        base.update(
            {
                "state": "running_under_wsl" if wsl_state else "not_native_windows",
                "usable": wsl_state,
                "present": wsl_state,
                "reason": "already inside WSL" if wsl_state else "not native Windows",
            }
        )
        return base

    exe = which("wsl.exe") or which("wsl")
    if not exe:
        base.update(
            {
                "state": "missing_executable",
                "reason": "wsl.exe not found on PATH",
                "next_step": "Ask before running `wsl --install` (admin elevation and reboot may be required).",
            }
        )
        return base

    base["wsl_exe_present"] = True
    base["wsl_exe"] = exe
    try:
        # Keep this as bytes. ``text=True`` can misdecode UTF-16LE/NUL output
        # from ``wsl -l -q`` and produce a false "no distro" diagnosis.
        proc = runner(
            [exe, "-l", "-q"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=8,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        base.update(
            {
                "state": "probe_failed",
                "reason": f"{type(exc).__name__}: {exc}",
                "next_step": "Run `wsl -l -q` manually in PowerShell and inspect stderr.",
            }
        )
        return base

    stdout = _decode_wsl_list_output(getattr(proc, "stdout", b""))
    stderr = _decode_wsl_list_output(getattr(proc, "stderr", b""))
    distros = _wsl_distro_lines(stdout)
    no_distro_marker = any(
        _wsl_no_distro_line(line)
        for text in (stdout, stderr)
        for line in text.splitlines()
    )
    base.update(
        {
            "returncode": getattr(proc, "returncode", None),
            "stdout": stdout.strip()[:1000],
            "stderr": stderr.strip()[:1000],
            "distributions": distros,
        }
    )
    if distros:
        launch_ok, launch_probe = _probe_wsl_default_launch(exe, runner=runner)
        base.update(launch_probe)
        if not launch_ok:
            launch_no_distro_marker = any(
                _wsl_no_distro_line(line)
                for text in (
                    str(launch_probe.get("launch_stdout") or ""),
                    str(launch_probe.get("launch_stderr") or ""),
                )
                for line in text.splitlines()
            )
            if launch_no_distro_marker:
                base.update(
                    {
                        "state": "no_installed_distributions",
                        "usable": False,
                        "present": False,
                        "distributions": [],
                        "reason": "wsl.exe launch probe reported zero installed distros",
                        "next_step": "Ask before running `wsl --install` (admin elevation and reboot may be required).",
                    }
                )
                return base
            base.update(
                {
                    "state": "distro_launch_failed",
                    "reason": "wsl.exe listed distro(s), but default distro launch did not complete",
                    "next_step": "Open the listed distro once, then rerun doctor; inspect launch_stdout/stderr if this persists.",
                }
            )
            return base
        base.update(
            {
                "state": "ready",
                "present": True,
                "usable": True,
                "reason": "wsl.exe present and at least one installed distro listed",
                "next_step": "Open the distro and run Goal Flight dispatch from the WSL checkout.",
            }
        )
        return base

    # wsl.exe present + no distro is NOT usable. Treating it as ready would send
    # dispatch into a POSIX path that has no Linux filesystem or shell yet.
    if getattr(proc, "returncode", 1) == 0 or no_distro_marker:
        state = "no_installed_distributions"
        reason = "wsl.exe present but `wsl -l -q` listed zero installed distros"
    else:
        state = "probe_failed"
        reason = stderr.splitlines()[0] if stderr.splitlines() else "wsl -l -q failed"
    base.update(
        {
            "state": state,
            "reason": reason,
            "next_step": "Ask before running `wsl --install` (admin elevation and reboot may be required).",
        }
    )
    return base


# --------------------------------------------------------------------------- #
# flock: drop-in subset of fcntl.                                             #
# POSIX -> re-export the real fcntl. Windows -> msvcrt byte-range locking.    #
# --------------------------------------------------------------------------- #
if is_windows():  # pragma: no cover - exercised only on Windows
    import msvcrt

    # fcntl.LOCK_* numeric values are POSIX-specific; on Windows we only need a
    # self-consistent set. msvcrt has no shared lock, so LOCK_SH maps to the
    # exclusive lock (advisory note: goal-flight uses LOCK_EX|LOCK_NB in practice).
    LOCK_SH = 0x1
    LOCK_EX = 0x2
    LOCK_NB = 0x4
    LOCK_UN = 0x8

    # msvcrt.locking() locks ``nbytes`` from the CURRENT file position. We seek to
    # 0 and lock the whole 2GiB-1 range (the documented whole-file idiom); unlock
    # MUST match the same offset+length.
    _WHOLE_FILE = 0x7FFFFFFF

    def _fd(fd_or_file) -> int:
        return fd_or_file if isinstance(fd_or_file, int) else fd_or_file.fileno()

    def flock(fd_or_file, operation: int) -> None:
        fd = _fd(fd_or_file)
        os.lseek(fd, 0, os.SEEK_SET)
        if operation & LOCK_UN:
            msvcrt.locking(fd, msvcrt.LK_UNLCK, _WHOLE_FILE)
            return
        non_blocking = bool(operation & LOCK_NB)
        # Errnos msvcrt raises when the byte-range is already locked (contention).
        _contended = {errno.EACCES, errno.EDEADLK, getattr(errno, "EDEADLOCK", errno.EDEADLK)}
        if non_blocking:
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, _WHOLE_FILE)
            except OSError as exc:
                # Contended non-blocking lock -> BlockingIOError so callers match
                # POSIX flock(LOCK_NB). Do NOT mask unrelated errors (EBADF/EINVAL).
                if exc.errno in _contended:
                    raise BlockingIOError(exc.errno, str(exc)) from exc
                raise
            return
        # Blocking lock: msvcrt.LK_LOCK only retries ~10x1s then raises, but POSIX
        # LOCK_EX blocks indefinitely -> loop until acquired so semantics match.
        while True:
            try:
                msvcrt.locking(fd, msvcrt.LK_LOCK, _WHOLE_FILE)
                return
            except OSError as exc:
                if exc.errno in _contended:
                    os.lseek(fd, 0, os.SEEK_SET)
                    continue
                raise
else:
    # POSIX: re-export the genuine article so behavior is identical.
    from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, LOCK_UN, flock  # noqa: F401


# --------------------------------------------------------------------------- #
# State directory.                                                            #
# POSIX path is preserved EXACTLY (/tmp/goal-flight-<uid>) -- note: on macOS  #
# tempfile.gettempdir() is $TMPDIR (/var/folders/...), NOT /tmp, so we must   #
# NOT route POSIX through gettempdir() or we relocate existing state.         #
# Windows has no /tmp and no getuid() -> gettempdir() + USERNAME.             #
# --------------------------------------------------------------------------- #
def _uid_tag() -> str:
    if is_windows():  # pragma: no cover - Windows only
        return os.environ.get("USERNAME") or os.environ.get("USER") or "user"
    return str(os.getuid())


def temp_base() -> Path:
    """Base temp dir: ``/tmp`` on POSIX (unchanged), ``gettempdir()`` on Windows."""
    if is_windows():  # pragma: no cover - Windows only
        return Path(tempfile.gettempdir())
    return Path("/tmp")


def default_state_dir() -> Path:
    """``<temp_base>/goal-flight-<uid-or-username>``.

    On POSIX this equals the historical ``/tmp/goal-flight-<os.getuid()>`` exactly.
    Callers that honor ``$GOALFLIGHT_STATE_DIR`` should use
    ``resolve_state_dir()`` so blank values fall back consistently.
    """
    return temp_base() / f"goal-flight-{_uid_tag()}"


def resolve_state_dir() -> Path:
    """Resolve ``$GOALFLIGHT_STATE_DIR`` with blank/whitespace falling back.

    ``os.environ.get("GOALFLIGHT_STATE_DIR", default)`` does not use the default
    when the variable is set to ``""``. Returning ``Path("")`` scatters state
    into the caller's cwd, so all state-dir users go through this call-time
    resolver.
    """
    raw = os.environ.get("GOALFLIGHT_STATE_DIR", "").strip()
    if raw:
        return Path(raw).expanduser()
    return default_state_dir()


def resolve_env_path(var: str, default) -> Path:
    """Resolve a path-valued env var with blank/whitespace falling back."""
    raw = os.environ.get(var, "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path(default).expanduser()


def _absolute_unfollowed(value: Path | str) -> Path:
    """Expand ``~`` and make absolute without following the final symlink.

    ``Path.resolve()`` would turn a pin symlink into a development checkout.
    Copy-paste hints must name the install location, not its target.
    """
    return Path(os.path.abspath(os.path.expanduser(str(value))))


def _looks_like_skill_root(root: Path) -> bool | None:
    """Return marker state, preserving an indeterminate stat as ``None``."""
    return _regular_file_status(root / "scripts" / "goalflight_messages.py")


def _candidate_skill_root(value: Path | str) -> Path | None:
    expanded = Path(os.path.expanduser(str(value)))
    if not expanded.is_absolute():
        return None
    root = _absolute_unfollowed(expanded)
    marker_status = _looks_like_skill_root(root)
    if marker_status is False:
        return None
    return root


def installed_skill_root() -> Path | None:
    """Skill root a non-maintainer controller should run tooling from.

    Precedence matches the rest of the codebase: ``$GOALFLIGHT_ROOT`` is the
    override and ``~/.goal-flight/skill`` is the default. That is the shell
    semantics of the pin literal `goalflight_setup` writes into AGENTS.md
    (``${GOALFLIGHT_ROOT:-~/.goal-flight/skill}``) and the order
    `goalflight_doctor._goalflight_skill_root` probes. Advertising a different
    root than doctor probes would re-create the split-install problem this
    function exists to close.

    An ABSOLUTE override is honoured even when it does not exist or does not
    look like a skill, because doctor honours it too. Second-guessing the
    override here would put the advertiser and doctor on different roots, which
    is the split this function exists to close: probing
    ``GOALFLIGHT_ROOT=/definitely/missing`` made an earlier draft advertise
    ``~/.goal-flight/skill`` while doctor named ``/definitely/missing``.

    A RELATIVE override is the one case we decline, and not out of judgement
    about usability: a relative path's meaning depends on the reader's cwd, and
    resolving it against the *emitter's* cwd is exactly how six live listeners
    ended up running ``scripts/...``. Falling back to the pin yields a path that
    means the same thing in every shell. A failed marker stat retains that pin
    so a transient filesystem error cannot seed the running checkout into rearm
    commands. Returns None only when the pin is definitely absent or not a file.
    """
    raw = os.environ.get("GOALFLIGHT_ROOT", "").strip()
    if raw:
        expanded = Path(os.path.expanduser(raw))
        if expanded.is_absolute():
            return _absolute_unfollowed(expanded)
    return _candidate_skill_root(Path.home() / ".goal-flight" / "skill")


def running_skill_root(running_file: Path | str | None = None) -> Path:
    """Skill root of the copy that is executing, always absolute."""
    raw = Path(running_file or __file__).expanduser()
    try:
        path = raw.resolve()
    except OSError:
        path = _absolute_unfollowed(raw)
    if path.parent.name == "scripts":
        return path.parent.parent
    return path.parent


def advertised_skill_root(*, running_file: Path | str | None = None) -> Path:
    """Install path for copy-paste hints; running copy only when none exists."""
    installed = installed_skill_root()
    if installed is not None:
        return installed
    return running_skill_root(running_file)


def advertised_script(name: str, *, running_file: Path | str | None = None) -> Path:
    """Absolute, tilde-free script path a peer controller should run."""
    return advertised_skill_root(running_file=running_file) / "scripts" / name


def gstack_browse_bin_candidates() -> list[Path]:
    """Candidate paths for the gstack headless browse binary.

    Order: explicit GSTACK_BROWSE_BIN, Claude-host install, canonical
    ~/.gstack install. Shared by doctor, setup, and dispatch provisioning so a
    ~/.gstack-only install is not falsely reported absent (ADAPTER-4).
    """
    candidates: list[Path] = []
    raw = os.environ.get("GSTACK_BROWSE_BIN", "").strip()
    if raw:
        candidates.append(Path(raw).expanduser())
    home = Path.home()
    candidates.extend(
        [
            home / ".claude/skills/gstack/browse/dist/browse",
            home / ".gstack/repos/gstack/browse/dist/browse",
        ]
    )
    seen: set[Path] = set()
    unique: list[Path] = []
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        unique.append(candidate)
    return unique


def resolve_gstack_browse_bin() -> Path | None:
    """First executable gstack browser, retaining an uncertain candidate.

    ``None`` is reserved for candidates proven absent, non-files, or
    non-executable. If stat/access raises, return the first uncertain path after
    checking later candidates for a confirmed executable; path-returning
    callers then preserve the capability instead of silently disabling it.
    """
    uncertain: Path | None = None
    for candidate in gstack_browse_bin_candidates():
        file_status = _regular_file_status(candidate)
        if file_status is None:
            uncertain = uncertain or candidate
            continue
        if file_status is False:
            continue
        try:
            if os.access(candidate, os.X_OK):
                return candidate
        except OSError:
            uncertain = uncertain or candidate
    return uncertain


# --------------------------------------------------------------------------- #
# Non-destructive liveness probe.                                            #
# POSIX: os.kill(pid, 0) (unchanged). Windows: OpenProcess +                  #
# GetExitCodeProcess -- NEVER os.kill(pid, 0). ctypes, zero wheels.          #
# --------------------------------------------------------------------------- #
def _positive_pid(value) -> int | None:
    """Return an exact positive integer PID; reject coercible lookalikes."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def pid_liveness(pid) -> bool | None:
    """Probe ``pid`` without collapsing an unavailable probe into death.

    ``True`` means the process is live, ``False`` means it is known not to
    exist, and ``None`` means the platform probe could not decide.
    """
    pid = _positive_pid(pid)
    if pid is None:
        return False

    if not is_windows():
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except OSError as exc:
            if exc.errno == errno.ESRCH:
                return False
            return None
        return True

    # Windows: query-only handle + exit code. A handle can still open a
    # just-exited process, so the exit-code check (STILL_ACTIVE == 259) is what
    # actually decides liveness. Access-denied means the process exists but is
    # protected -> treat as alive.  pragma: no cover - Windows only
    import ctypes  # pragma: no cover
    from ctypes import wintypes  # pragma: no cover

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000  # pragma: no cover
    STILL_ACTIVE = 259  # pragma: no cover
    ERROR_ACCESS_DENIED = 5  # pragma: no cover
    ERROR_NOT_ENOUGH_MEMORY = 8  # pragma: no cover
    ERROR_INVALID_PARAMETER = 87  # pragma: no cover

    # ctypes.WinDLL exists only on Windows. Missing it means this host is not a
    # Windows ctypes (lied/simulated platform) — UNKNOWN, not a crash. A later
    # kernel32 load OSError is a real API failure and is left uncaught.
    windll = getattr(ctypes, "WinDLL", None)  # pragma: no cover
    if windll is None:  # pragma: no cover
        return None
    kernel32 = windll("kernel32", use_last_error=True)  # pragma: no cover
    kernel32.OpenProcess.restype = wintypes.HANDLE  # pragma: no cover
    kernel32.OpenProcess.argtypes = (  # pragma: no cover
        wintypes.DWORD,
        wintypes.BOOL,
        wintypes.DWORD,
    )
    handle = kernel32.OpenProcess(  # pragma: no cover
        PROCESS_QUERY_LIMITED_INFORMATION, False, pid
    )
    if not handle:  # pragma: no cover
        error = ctypes.get_last_error()
        if error == ERROR_ACCESS_DENIED:
            # Process exists; QUERY_LIMITED_INFORMATION was denied.
            return True
        if error == ERROR_INVALID_PARAMETER:
            # Documented no-such-process for a positive PID. Idle/PID 0 is
            # already rejected by _positive_pid (MSDN also uses 87 for Idle).
            return False
        if error == ERROR_NOT_ENOUGH_MEMORY:
            # Probe failed under memory pressure; not a liveness fact.
            return None
        # Unclassified last-error is not proof the PID is live or dead.
        return None
    try:  # pragma: no cover
        # Declare signatures so 64-bit HANDLE/exit-code marshal correctly (ctypes
        # defaults to int=32-bit, which truncates handles on 64-bit Windows).
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        code = wintypes.DWORD()
        ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        if not ok:
            return None
        return code.value == STILL_ACTIVE
    finally:  # pragma: no cover
        kernel32.CloseHandle(handle)


def pid_alive(pid) -> bool:
    """Boolean compatibility view of :func:`pid_liveness`.

    Existing callers retain their ``bool`` contract. An indeterminate probe is
    conservatively live here so a boolean-only caller cannot authorize cleanup
    from missing evidence. Liveness code that needs the distinction uses
    :func:`pid_liveness` directly.
    """
    return pid_liveness(pid) is not False


def _darwin_process_bsd_info(pid: int) -> dict[str, int] | None:
    if sys.platform != "darwin":
        return None
    try:
        import ctypes

        class ProcBsdInfo(ctypes.Structure):
            _fields_ = [
                ("pbi_flags", ctypes.c_uint32),
                ("pbi_status", ctypes.c_uint32),
                ("pbi_xstatus", ctypes.c_uint32),
                ("pbi_pid", ctypes.c_uint32),
                ("pbi_ppid", ctypes.c_uint32),
                ("pbi_uid", ctypes.c_uint32),
                ("pbi_gid", ctypes.c_uint32),
                ("pbi_ruid", ctypes.c_uint32),
                ("pbi_rgid", ctypes.c_uint32),
                ("pbi_svuid", ctypes.c_uint32),
                ("pbi_svgid", ctypes.c_uint32),
                ("rfu_1", ctypes.c_uint32),
                ("pbi_comm", ctypes.c_char * 16),
                ("pbi_name", ctypes.c_char * 32),
                ("pbi_nfiles", ctypes.c_uint32),
                ("pbi_pgid", ctypes.c_uint32),
                ("pbi_pjobc", ctypes.c_uint32),
                ("e_tdev", ctypes.c_uint32),
                ("e_tpgid", ctypes.c_uint32),
                ("pbi_nice", ctypes.c_int32),
                ("pbi_start_tvsec", ctypes.c_uint64),
                ("pbi_start_tvusec", ctypes.c_uint64),
            ]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        libproc.proc_pidinfo.argtypes = (
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_uint64,
            ctypes.c_void_p,
            ctypes.c_int,
        )
        libproc.proc_pidinfo.restype = ctypes.c_int
        info = ProcBsdInfo()
        size = ctypes.sizeof(info)
        read = libproc.proc_pidinfo(pid, 3, 0, ctypes.byref(info), size)
        if read != size or int(info.pbi_pid) != pid:
            return None
        return {
            "pid": int(info.pbi_pid),
            "uid": int(info.pbi_uid),
            "status": int(info.pbi_status),
            "ppid": int(info.pbi_ppid),
            "pgid": int(info.pbi_pgid),
            "start_tvsec": int(info.pbi_start_tvsec),
            "start_tvusec": int(info.pbi_start_tvusec),
        }
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def process_owner_uid(pid: int) -> int | None:
    """Return a Darwin PID's effective owner UID when proc_pidinfo proves it."""
    info = _darwin_process_bsd_info(pid)
    return info.get("uid") if info is not None else None


def _darwin_process_sysctl_info(pid: int) -> dict[str, int] | None:
    """Read the cross-user process start time from ``kern.proc.pid``."""
    if sys.platform != "darwin":
        return None
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        sysctl = libc.sysctl
        sysctl.argtypes = [
            ctypes.POINTER(ctypes.c_int),
            ctypes.c_uint,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t),
            ctypes.c_void_p,
            ctypes.c_size_t,
        ]
        sysctl.restype = ctypes.c_int
        mib = (ctypes.c_int * 4)(1, 14, 1, pid)  # CTL_KERN, KERN_PROC, KERN_PROC_PID
        size = ctypes.c_size_t()
        if sysctl(mib, len(mib), None, ctypes.byref(size), None, 0) != 0:
            return None
        # kp_proc.p_starttime is the leading timeval in extern_proc. On LP64
        # macOS (arm64 and x86_64) struct timeval is {long tv_sec; int tv_usec}:
        # tv_sec is 8 bytes at offset 0 and tv_usec 4 bytes at offset 8,
        # followed by 4 padding bytes, so read the fields at those widths.
        timeval_bytes = ctypes.sizeof(ctypes.c_int64) + ctypes.sizeof(ctypes.c_int32)
        if size.value < timeval_bytes:
            return None
        raw = ctypes.create_string_buffer(size.value)
        if sysctl(mib, len(mib), raw, ctypes.byref(size), None, 0) != 0:
            return None
        # A process can exit between the two calls; a short or empty copy is
        # not a start time.
        if size.value < timeval_bytes:
            return None
        start_tvsec = ctypes.c_int64.from_buffer(raw, 0).value
        start_tvusec = ctypes.c_int32.from_buffer(raw, ctypes.sizeof(ctypes.c_int64)).value
        if start_tvsec <= 0 or not 0 <= start_tvusec < 1_000_000:
            return None
        return {
            "pid": pid,
            "start_tvsec": int(start_tvsec),
            "start_tvusec": int(start_tvusec),
        }
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def darwin_process_snapshot(
    *, require_complete: bool = False,
) -> list[dict[str, int]] | None:
    """Return Darwin process parent/status rows without invoking ``ps``."""
    return _darwin_process_snapshot(
        complete=require_complete,
        include_identity=False,
        uid_only=require_complete,
    )


def _darwin_process_snapshot(
    *,
    complete: bool,
    include_identity: bool,
    uid_only: bool,
    deadline: float | None = None,
) -> list[dict[str, int | str]] | None:
    """Read one Darwin process census, optionally requiring every live row."""
    if sys.platform != "darwin":
        return None
    try:
        import ctypes

        class ProcBsdInfo(ctypes.Structure):
            _fields_ = [
                ("pbi_flags", ctypes.c_uint32),
                ("pbi_status", ctypes.c_uint32),
                ("pbi_xstatus", ctypes.c_uint32),
                ("pbi_pid", ctypes.c_uint32),
                ("pbi_ppid", ctypes.c_uint32),
                ("pbi_uid", ctypes.c_uint32),
                ("pbi_gid", ctypes.c_uint32),
                ("pbi_ruid", ctypes.c_uint32),
                ("pbi_rgid", ctypes.c_uint32),
                ("pbi_svuid", ctypes.c_uint32),
                ("pbi_svgid", ctypes.c_uint32),
                ("rfu_1", ctypes.c_uint32),
                ("pbi_comm", ctypes.c_char * 16),
                ("pbi_name", ctypes.c_char * 32),
                ("pbi_nfiles", ctypes.c_uint32),
                ("pbi_pgid", ctypes.c_uint32),
                ("pbi_pjobc", ctypes.c_uint32),
                ("e_tdev", ctypes.c_uint32),
                ("e_tpgid", ctypes.c_uint32),
                ("pbi_nice", ctypes.c_int32),
                ("pbi_start_tvsec", ctypes.c_uint64),
                ("pbi_start_tvusec", ctypes.c_uint64),
            ]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        libproc.proc_listpids.argtypes = (
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_void_p,
            ctypes.c_int,
        )
        libproc.proc_listpids.restype = ctypes.c_int
        libproc.proc_pidinfo.argtypes = (
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_uint64,
            ctypes.c_void_p,
            ctypes.c_int,
        )
        libproc.proc_pidinfo.restype = ctypes.c_int
        capacity = 4096
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                return None
            pid_buffer = (ctypes.c_int * capacity)()
            byte_count = libproc.proc_listpids(
                4 if uid_only else 1,
                os.geteuid() if uid_only else 0,
                pid_buffer,
                ctypes.sizeof(pid_buffer),
            )
            if complete and byte_count <= 0:
                return None
            if deadline is not None and time.monotonic() >= deadline:
                return None
            if byte_count < ctypes.sizeof(pid_buffer):
                break
            capacity *= 2
            if capacity > 131072:
                return None
        rows: list[dict[str, int]] = []
        listed_pids = 0
        for index in range(max(0, byte_count // ctypes.sizeof(ctypes.c_int))):
            if deadline is not None and time.monotonic() >= deadline:
                return None
            pid = int(pid_buffer[index])
            if pid <= 0:
                continue
            listed_pids += 1
            info = ProcBsdInfo()
            if libproc.proc_pidinfo(
                pid, 3, 0, ctypes.byref(info), ctypes.sizeof(info)
            ) != ctypes.sizeof(info):
                if complete:
                    # Cleanup census evidence stays native; do not fall back
                    # to one `ps` subprocess per unreadable process row.
                    if deadline is not None and time.monotonic() >= deadline:
                        return None
                    zombie_info = _darwin_process_bsd_info(pid)
                    if deadline is not None and time.monotonic() >= deadline:
                        return None
                    if zombie_info is not None and zombie_info["status"] == 5:
                        continue
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        continue
                    except OSError:
                        return None
                    if deadline is not None and time.monotonic() >= deadline:
                        return None
                    return None
                continue
            if deadline is not None and time.monotonic() >= deadline:
                return None
            if int(info.pbi_pid) != pid:
                if complete:
                    return None
                continue
            row: dict[str, int | str] = {
                "pid": int(info.pbi_pid),
                "ppid": int(info.pbi_ppid),
                "pgid": int(info.pbi_pgid),
                "status": int(info.pbi_status),
            }
            if include_identity:
                if not info.pbi_start_tvsec or info.pbi_start_tvusec >= 1_000_000:
                    return None
                row.update(
                    {
                        "uid": int(info.pbi_uid),
                        "start_token": (
                            f"darwin:{int(info.pbi_start_tvsec)}:"
                            f"{int(info.pbi_start_tvusec)}"
                        ),
                    }
                )
            rows.append(row)
        # A non-empty process list with no readable rows means the process
        # table probe was denied or failed for every candidate. Do not turn
        # that absence of evidence into an empty, idle-looking snapshot.
        if deadline is not None and time.monotonic() >= deadline:
            return None
        if complete and (
            not rows or os.getpid() not in {row["pid"] for row in rows}
        ):
            return None
        return rows if rows or not listed_pids else None
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def _darwin_process_cleanup_snapshot(
    *, deadline: float | None = None,
) -> list[dict[str, int | str]] | None:
    """Return a complete identity-bearing Darwin census for terminal cleanup."""
    return _darwin_process_snapshot(
        complete=True, include_identity=True, uid_only=True, deadline=deadline
    )


def _parse_darwin_process_args_environment(
    raw: bytes,
) -> tuple[str, list[bytes], list[bytes]] | None:
    """Parse KERN_PROCARGS2 through the environment-list terminator."""
    if len(raw) < 5:
        return None
    argc = int.from_bytes(raw[:4], sys.byteorder, signed=True)
    if not 0 < argc < 65536:
        return None
    cursor = 4
    exec_end = raw.find(b"\0", cursor)
    if exec_end < 0 or exec_end == cursor:
        return None
    executable = os.fsdecode(raw[4:exec_end])
    cursor = exec_end + 1
    while cursor < len(raw) and raw[cursor] == 0:
        cursor += 1

    argv: list[bytes] = []
    for _ in range(argc):
        end = raw.find(b"\0", cursor)
        if end < 0:
            return None
        argv.append(raw[cursor:end])
        cursor = end + 1

    environment: list[bytes] = []
    while True:
        if cursor >= len(raw):
            return None
        end = raw.find(b"\0", cursor)
        if end < 0:
            return None
        if end == cursor:
            return executable, argv, environment
        environment.append(raw[cursor:end])
        cursor = end + 1


def _darwin_process_args_environment(
    pid: int,
    *,
    deadline: float | None = None,
) -> tuple[str, list[bytes], list[bytes]] | None:
    """Read KERN_PROCARGS2 once and preserve argv/environment boundaries."""
    if sys.platform != "darwin":
        return None
    try:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        libc = ctypes.CDLL(None, use_errno=True)
        sysctl = libc.sysctl
        sysctl.argtypes = [
            ctypes.POINTER(ctypes.c_int),
            ctypes.c_uint,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t),
            ctypes.c_void_p,
            ctypes.c_size_t,
        ]
        sysctl.restype = ctypes.c_int
        mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2
        size = ctypes.c_size_t()
        if sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0 or size.value < 4:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        buffer = (ctypes.c_ubyte * size.value)()
        actual = ctypes.c_size_t(size.value)
        if sysctl(mib, 3, buffer, ctypes.byref(actual), None, 0) != 0:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        if actual.value != size.value or actual.value < 4:
            return None
        raw = bytes(buffer[: actual.value])
        parsed = _parse_darwin_process_args_environment(raw)
        if deadline is not None and time.monotonic() >= deadline:
            return None
        return parsed
    except (OSError, AttributeError, TypeError, ValueError):
        return None


def _process_environment(
    pid: int,
    *,
    deadline: float | None = None,
) -> list[str] | None:
    """Read complete process environment entries; None means unknown."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if deadline is not None and time.monotonic() >= deadline:
        return None
    if sys.platform.startswith("linux"):
        try:
            raw = Path(f"/proc/{pid}/environ").read_bytes()
        except OSError:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        if not raw:
            return []
        if not raw.endswith(b"\0"):
            return None
        entries = raw[:-1].split(b"\0")
    elif sys.platform == "darwin":
        parsed = _darwin_process_args_environment(pid, deadline=deadline)
        if parsed is None:
            return None
        _executable, _argv, entries = parsed
    else:
        return None
    if any(not entry or b"=" not in entry or entry.startswith(b"=") for entry in entries):
        return None
    return [os.fsdecode(entry) for entry in entries]


def _process_cwd(
    pid: int,
    *,
    deadline: float | None = None,
) -> str | None:
    """Read a process cwd through native OS process APIs, without a subprocess."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if deadline is not None and time.monotonic() >= deadline:
        return None
    if sys.platform.startswith("linux"):
        try:
            cwd = os.readlink(f"/proc/{pid}/cwd")
        except OSError:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        return cwd
    if sys.platform != "darwin":
        return None
    try:
        class VInfoStat(ctypes.Structure):
            _fields_ = [
                ("dev", ctypes.c_uint32), ("mode", ctypes.c_uint16),
                ("nlink", ctypes.c_uint16), ("ino", ctypes.c_uint64),
                ("uid", ctypes.c_uint32), ("gid", ctypes.c_uint32),
                ("atime", ctypes.c_int64), ("atimensec", ctypes.c_int64),
                ("mtime", ctypes.c_int64), ("mtimensec", ctypes.c_int64),
                ("ctime", ctypes.c_int64), ("ctimensec", ctypes.c_int64),
                ("birthtime", ctypes.c_int64), ("birthtimensec", ctypes.c_int64),
                ("size", ctypes.c_int64), ("blocks", ctypes.c_int64),
                ("blksize", ctypes.c_int32), ("flags", ctypes.c_uint32),
                ("generation", ctypes.c_uint32), ("rdev", ctypes.c_uint32),
                ("qspare1", ctypes.c_int64), ("qspare2", ctypes.c_int64),
            ]

        class VnodeInfo(ctypes.Structure):
            _fields_ = [
                ("stat", VInfoStat), ("vnode_type", ctypes.c_int),
                ("padding", ctypes.c_int), ("fsid", ctypes.c_int32 * 2),
            ]

        class VnodeInfoPath(ctypes.Structure):
            _fields_ = [("info", VnodeInfo), ("path", ctypes.c_char * 1024)]

        class ProcVnodePathInfo(ctypes.Structure):
            _fields_ = [("cwd", VnodeInfoPath), ("root", VnodeInfoPath)]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        libproc.proc_pidinfo.argtypes = (
            ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int,
        )
        libproc.proc_pidinfo.restype = ctypes.c_int
        info = ProcVnodePathInfo()
        size = ctypes.sizeof(info)
        if libproc.proc_pidinfo(pid, 9, 0, ctypes.byref(info), size) != size:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        raw_path = bytes(info.cwd.path).split(b"\0", 1)[0]
        return os.fsdecode(raw_path) if raw_path else None
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def pid_is_zombie(pid: int) -> bool | None:
    """Return zombie/dead state, or ``None`` when process state is unavailable.

    ``kill(pid, 0)`` deliberately treats an unreaped zombie as present. Wake
    coverage needs the stricter distinction because a forked child can retain
    an inherited lock after the recorded owner exits.
    """
    pid_int = _positive_pid(pid)
    if pid_int is None:
        return None
    if is_windows():  # Windows liveness already checks STILL_ACTIVE.
        liveness = pid_liveness(pid_int)
        return None if liveness is None else not liveness
    if sys.platform == "darwin":
        info = _darwin_process_bsd_info(pid_int)
        if info is not None:
            return info["status"] == 5  # SZOMB
    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid_int}/stat").read_text(encoding="utf-8")
            fields = stat[stat.rfind(")") + 2 :].split()
            return fields[0] in {"Z", "X"}
        except (IndexError, OSError):
            return None
    try:
        probe = subprocess.run(
            ["ps", "-o", "stat=", "-p", str(pid_int)],
            capture_output=True,
            text=True,
            check=False,
            timeout=1.0,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    state = probe.stdout.strip()
    if probe.returncode != 0 or not state:
        return True if not pid_alive(pid_int) else None
    return state.startswith(("Z", "X"))


def windows_process_identity(pid) -> dict | None:
    """Native-Windows process identity from creation FILETIME.

    A pid alone is unsafe for cleanup because Windows can reuse it. The creation
    time from GetProcessTimes is the minimum identity token we require before
    terminating a stale pidfile entry.
    """
    pid_int = _positive_pid(pid)
    if pid_int is None or not is_windows():
        return None

    import ctypes  # pragma: no cover
    from ctypes import wintypes  # pragma: no cover

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000  # pragma: no cover
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # pragma: no cover
    kernel32.OpenProcess.restype = wintypes.HANDLE  # pragma: no cover
    kernel32.OpenProcess.argtypes = (  # pragma: no cover
        wintypes.DWORD,
        wintypes.BOOL,
        wintypes.DWORD,
    )
    handle = kernel32.OpenProcess(  # pragma: no cover
        PROCESS_QUERY_LIMITED_INFORMATION, False, pid_int
    )
    if not handle:  # pragma: no cover
        return None
    try:  # pragma: no cover
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.GetProcessTimes.argtypes = (
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        )
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        created = wintypes.FILETIME()
        exited = wintypes.FILETIME()
        kernel = wintypes.FILETIME()
        user = wintypes.FILETIME()
        if not kernel32.GetProcessTimes(
            handle,
            ctypes.byref(created),
            ctypes.byref(exited),
            ctypes.byref(kernel),
            ctypes.byref(user),
        ):
            return None
        creation_time = (int(created.dwHighDateTime) << 32) | int(created.dwLowDateTime)
        return {
            "pid": pid_int,
            "creation_time": str(creation_time),
            "identity_source": "windows_get_process_times",
        }
    finally:  # pragma: no cover
        kernel32.CloseHandle(handle)


def process_start_identity(pid: int, *, include_ancestry: bool = False) -> dict | None:
    """Return a PID-reuse-safe, fine-grained process start identity when available."""
    if _positive_pid(pid) is None or not pid_alive(pid):
        return None

    if is_windows():
        # An identity probe must never raise. Its callers decide whether a worker
        # is alive, and an exception escaping here reaches a dispatch as a crash
        # rather than as "identity unavailable" -- the failure mode this whole
        # start-token change exists to remove. `windows_process_identity` reaches
        # for ctypes.WinDLL, which does not exist off Windows, so a host that
        # merely REPORTS Windows (a patched probe, a mis-detection, a stubbed
        # platform) would otherwise die here instead of degrading to the
        # coarser lstart+comm path.
        try:
            identity = windows_process_identity(pid)
        except Exception:
            return None
        created = identity.get("creation_time") if isinstance(identity, dict) else None
        if created:
            return {"pid": pid, "start_token": f"windows:{created}"}
        return None

    if sys.platform == "darwin":
        info = _darwin_process_bsd_info(pid)
        if info is None:
            info = _darwin_process_sysctl_info(pid)
        if info is None or not info["start_tvsec"]:
            return None
        token = f"darwin:{info['start_tvsec']}:{info['start_tvusec']}"
        snapshot = {"pid": pid, "start_token": token}
        if include_ancestry:
            if "ppid" not in info:
                return None
            try:
                session_id = os.getsid(pid)
            except OSError:
                return None
            snapshot.update({"ppid": info["ppid"], "session_id": session_id})
        return snapshot

    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
            # The comm field may contain spaces and parentheses. Everything
            # after its final ')' starts at field 3; starttime is field 22.
            fields = stat[stat.rfind(")") + 2 :].split()
            start_ticks = fields[19]
            try:
                boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(
                    encoding="utf-8"
                ).strip()
            except OSError:
                return None
            if not boot_id:
                return None
            snapshot = {"pid": pid, "start_token": f"linux:{boot_id}:{start_ticks}"}
            if include_ancestry:
                snapshot.update(
                    {
                        "ppid": int(fields[1]),
                        "session_id": int(fields[3]),
                    }
                )
            return snapshot
        except (IndexError, OSError, ValueError):
            return None

    return None


def process_argv(pid: int, *, expected_basename: str | None = None) -> list[str] | None:
    """Read one live process's argv without flattening argument boundaries.

    An empty list means the PID exited during the read. ``None`` means argv
    could not be read reliably. This is intentionally separate from ``ps``'s
    display string, which cannot prove that argv[1] is an exact script path.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None

    if sys.platform.startswith("linux"):
        try:
            raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        except FileNotFoundError:
            return []
        except OSError:
            return None
        if not raw:
            return None
        fields = raw.split(b"\0")
        if fields and fields[-1] == b"":
            fields.pop()
        return [os.fsdecode(field) for field in fields]

    if sys.platform == "darwin":
        # KERN_PROCARGS2 preserves argv boundaries, unlike ps(1)'s `args`.
        # Padding and an empty argv[0] are indistinguishable, so validate the
        # first value against the executable path before trusting its index.
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            sysctl = libc.sysctl
            sysctl.argtypes = [
                ctypes.POINTER(ctypes.c_int),
                ctypes.c_uint,
                ctypes.c_void_p,
                ctypes.POINTER(ctypes.c_size_t),
                ctypes.c_void_p,
                ctypes.c_size_t,
            ]
            sysctl.restype = ctypes.c_int
            mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2
            size = ctypes.c_size_t()
            if sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0 or size.value < 4:
                return None
            buffer = (ctypes.c_ubyte * size.value)()
            actual = ctypes.c_size_t(size.value)
            if sysctl(mib, 3, buffer, ctypes.byref(actual), None, 0) != 0:
                return None
            if not 4 <= actual.value <= size.value:
                return None
            raw = bytes(buffer[: actual.value])
            argc = int.from_bytes(raw[:4], sys.byteorder, signed=True)
            if not 0 < argc < 65536:
                return None
            exec_end = raw.find(b"\0", 4)
            if exec_end < 0:
                return None
            executable = os.fsdecode(raw[4:exec_end])
            argv_start = exec_end + 1
            while argv_start < len(raw) and raw[argv_start] == 0:
                argv_start += 1
            fields = raw[argv_start:].split(b"\0")
            if len(fields) - 1 < argc:
                return None
            argv = [os.fsdecode(field) for field in fields[:argc]]
            expected = str(expected_basename or "").strip().lower()
            argv0 = os.path.basename(argv[0]).lower() if argv and argv[0] else ""
            executable_name = os.path.basename(executable).lower()
            if not argv0 or (
                expected and expected not in argv0
            ) or (not expected and argv0 != executable_name):
                return None
            return argv
        except (OSError, AttributeError, TypeError, ValueError):
            return None

    return None


def process_identity_matches(pid: int, start_token: str) -> bool | None:
    """Compare one process generation, returning UNKNOWN on probe failure.

    ``False`` is reserved for proof that the PID is absent or now names a
    different generation. A witness loop can therefore retain its lock on
    ``None`` without mistaking an unavailable identity probe for a dead host.
    """
    if (
        isinstance(pid, bool)
        or not isinstance(pid, int)
        or pid <= 0
        or not isinstance(start_token, str)
        or not start_token
    ):
        return None
    try:
        current = process_start_identity(pid)
    except Exception:
        return None
    if isinstance(current, dict) and current.get("start_token"):
        return bool(
            current.get("pid") == pid
            and current.get("start_token") == start_token
        )

    if is_windows():
        # OpenProcess failures do not expose enough information here to reserve
        # False for proven absence. Keep the delivery-safe UNKNOWN default.
        return None  # pragma: no cover - Windows only

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return None
    except OSError as exc:
        if exc.errno == errno.ESRCH:
            return False
        return None
    except Exception:
        return None
    return None


@lru_cache(maxsize=1)
def _current_boot_time() -> float | None:
    """Return the current boot epoch when the operating system exposes it."""
    if sys.platform.startswith("linux"):
        try:
            for line in Path("/proc/stat").read_text(encoding="ascii").splitlines():
                if line.startswith("btime "):
                    return float(line.split()[1])
        except (OSError, UnicodeError, ValueError, IndexError):
            return None
        return None
    if sys.platform != "darwin":
        return None
    try:
        result = subprocess.run(
            ["sysctl", "-n", "kern.boottime"],
            capture_output=True,
            text=True,
            timeout=3,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    match = re.search(r"\bsec\s*=\s*([0-9]+)\b", result.stdout)
    return float(match.group(1)) if match else None


def timestamp_predates_current_boot(timestamp: object) -> bool | None:
    """Return whether an epoch timestamp safely predates this boot."""
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
        return None
    try:
        value = float(timestamp)
    except (OverflowError, TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    boot_time = _current_boot_time()
    if boot_time is None:
        return None
    return value < boot_time - 60


def _windows_identity_matches(expected_identity: dict | None, current_identity: dict | None) -> tuple[bool, str]:
    if not isinstance(expected_identity, dict):
        return False, "missing_expected_identity"
    expected = (
        expected_identity.get("creation_time")
        or expected_identity.get("creation_time_filetime")
        or expected_identity.get("create_time")
    )
    if expected in (None, ""):
        return False, "missing_expected_creation_time"
    if not isinstance(current_identity, dict):
        return False, "missing_current_identity"
    current = (
        current_identity.get("creation_time")
        or current_identity.get("creation_time_filetime")
        or current_identity.get("create_time")
    )
    if current in (None, ""):
        return False, "missing_current_creation_time"
    if str(expected) != str(current):
        return False, "creation_time_mismatch"
    return True, "matched"


def kill_pid(
    pid,
    sig: int | None = None,
    *,
    pgid=None,
    process_group: bool = True,
    expected_identity: dict | None = None,
    fallback_to_pid: bool = True,
) -> bool:
    """Best-effort stale-worker kill with native-Windows degradation.

    POSIX callers historically reap a worker's whole process group with
    ``os.killpg`` because bash-tail / ACP workers can leave child processes.
    Identity-sensitive callers can disable the bare-PID fallback and perform
    their own generation recheck before retrying.
    Native Windows has no ``os.killpg`` and this project intentionally does not
    add Job Objects for a native dispatch port. A bare pid is unsafe there
    because pid reuse can target an unrelated process, so Windows kills require
    a recorded creation-time identity that still matches the live pid.
    """
    pid_int = _positive_pid(pid)
    if pid_int is None or pid_int == 1:
        return False
    kill_signal = sig if sig is not None else getattr(signal, "SIGTERM", 15)

    if is_windows():  # pragma: no cover - covered by mocks on non-Windows
        current_identity = windows_process_identity(pid_int)
        identity_ok, identity_reason = _windows_identity_matches(
            expected_identity, current_identity
        )
        if not identity_ok:
            log.warning(
                "windows kill_pid skipped pid=%s reason=%s expected=%r current=%r",
                pid_int,
                identity_reason,
                expected_identity,
                current_identity,
            )
            return False
        try:
            os.kill(pid_int, kill_signal)
            return True
        except (OSError, ValueError):
            # Windows supports only a narrow signal set. OSError usually means
            # the tracked stale pid already exited or is access-denied; ValueError
            # means the requested signal is unsupported. Treat as "not killed" but
            # never as an orchestrator crash; the native control plane is degraded by
            # design.
            return False

    if process_group:
        target = pid_int if pgid is None else _positive_pid(pgid)
        if target is None or target == 1:
            return False
        try:
            os.killpg(target, kill_signal)
            return True
        except (ProcessLookupError, PermissionError):
            if not fallback_to_pid:
                return False
            try:
                os.kill(pid_int, kill_signal)
                return True
            except (ProcessLookupError, PermissionError):
                return False

    try:
        os.kill(pid_int, kill_signal)
        return True
    except (ProcessLookupError, PermissionError):
        return False
