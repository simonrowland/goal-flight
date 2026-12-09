"""Compatibility safety-boundary regression tests."""

from __future__ import annotations

import errno
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_compat  # noqa: E402


def test_path_resolution_failure_is_denied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    candidate = allowed / "link" / "secret"
    original_resolve = Path.resolve

    def fail_candidate_resolution(self: Path, *args, **kwargs):
        if self == candidate:
            raise OSError(errno.EACCES, "resolution denied")
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fail_candidate_resolution)
    assert goalflight_compat.path_is_under(candidate, [allowed]) is False


def _procargs_environment_bytes(*, argc: int, payload: bytes) -> bytes:
    return argc.to_bytes(4, sys.byteorder, signed=True) + b"/usr/bin/python\0" + payload


def test_darwin_process_environment_parser_requires_complete_termination() -> None:
    complete = _procargs_environment_bytes(
        argc=2,
        payload=(
            b"python\0worker.py\0GOALFLIGHT_DISPATCH_ID=dispatch\0"
            b"\0ptr_munge=platform-data\0main_stack=platform-data"
        ),
    )

    parsed = goalflight_compat._parse_darwin_process_args_environment(complete)

    assert parsed == (
        "/usr/bin/python",
        [b"python", b"worker.py"],
        [b"GOALFLIGHT_DISPATCH_ID=dispatch"],
    )
    no_empty_environment_terminator = _procargs_environment_bytes(
        argc=2,
        payload=b"python\0worker.py\0GOALFLIGHT_DISPATCH_ID=dispatch\0",
    )
    missing_value_nul = _procargs_environment_bytes(
        argc=2,
        payload=b"python\0worker.py\0GOALFLIGHT_DISPATCH_ID=dispatch",
    )
    assert goalflight_compat._parse_darwin_process_args_environment(
        no_empty_environment_terminator
    ) is None
    assert goalflight_compat._parse_darwin_process_args_environment(
        missing_value_nul
    ) is None


def test_darwin_process_environment_parser_accepts_empty_list_terminator() -> None:
    terminated = _procargs_environment_bytes(
        argc=2,
        payload=b"python\0worker.py\0GOALFLIGHT_DISPATCH_ID=dispatch\0\0",
    )

    assert goalflight_compat._parse_darwin_process_args_environment(terminated) == (
        "/usr/bin/python",
        [b"python", b"worker.py"],
        [b"GOALFLIGHT_DISPATCH_ID=dispatch"],
    )


def test_darwin_process_environment_parser_rejects_truncated_environment_suffix() -> None:
    truncated = _procargs_environment_bytes(
        argc=2,
        payload=(
            b"python\0worker.py\0GOALFLIGHT_DISPATCH_ID=dispatch\0"
            b"TRUNCATED-SUFFIX"
        ),
    )

    assert goalflight_compat._parse_darwin_process_args_environment(truncated) is None


def test_darwin_process_environment_parser_rejects_truncated_arguments() -> None:
    truncated = _procargs_environment_bytes(argc=2, payload=b"python\0")

    assert goalflight_compat._parse_darwin_process_args_environment(truncated) is None


def test_path_is_under_allows_missing_in_root_path(tmp_path: Path) -> None:
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    assert (
        goalflight_compat.path_is_under(allowed / "not-created-yet", [allowed])
        is True
    )


def test_path_is_under_denies_symlink_escape(tmp_path: Path) -> None:
    allowed = tmp_path / "allowed"
    outside = tmp_path / "outside"
    allowed.mkdir()
    outside.mkdir()
    (allowed / "link").symlink_to(outside, target_is_directory=True)
    assert (
        goalflight_compat.path_is_under(allowed / "link" / "secret", [allowed])
        is False
    )


def test_gstack_stat_failure_keeps_uncertain_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate = tmp_path / "browse"
    candidate.write_text("#!/bin/sh\n", encoding="utf-8")
    candidate.chmod(0o700)
    original_stat = os.stat

    def fail_candidate_stat(path, *args, **kwargs):
        if isinstance(path, (str, os.PathLike)) and Path(path) == candidate:
            raise OSError(errno.ESTALE, "stale browser binary")
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_compat, "gstack_browse_bin_candidates", lambda: [candidate]
    )
    monkeypatch.setattr(os, "stat", fail_candidate_stat)
    assert goalflight_compat.resolve_gstack_browse_bin() == candidate


def test_gstack_missing_candidate_is_definitely_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = tmp_path / "missing-browse"
    monkeypatch.setattr(
        goalflight_compat, "gstack_browse_bin_candidates", lambda: [missing]
    )
    assert goalflight_compat.resolve_gstack_browse_bin() is None


def test_process_identity_match_wins_when_token_predates_faked_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    monkeypatch.setattr(
        goalflight_compat,
        "process_start_identity",
        lambda pid: {"pid": pid, "start_token": "darwin:900:0"},
    )

    assert goalflight_compat.process_identity_matches(
        4242, "darwin:900:0"
    ) is True


def test_boot_timestamp_requires_sixty_second_skew_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)

    assert goalflight_compat.timestamp_predates_current_boot(939.999) is True
    assert goalflight_compat.timestamp_predates_current_boot(940.0) is False
    assert goalflight_compat.timestamp_predates_current_boot("996") is None


def test_darwin_boot_time_is_unknown_when_sysctl_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_compat.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("sysctl unavailable")),
    )
    goalflight_compat._current_boot_time.cache_clear()

    assert goalflight_compat.timestamp_predates_current_boot(1.0) is None
