"""--os-sandbox opt-in passthrough for the bash-shape codex worker.

Covers: profile resolution + precedence, the codex --sandbox mapping (off ->
danger-full-access), that the always-forbidden bypass flags never leak, the
--read-only/--os-sandbox conflict guard, the required 'off' dispatch log, and
that the profile survives backlog drain via the canonical replay argv.

Repo convention: case_* functions invoked by main(), run as `python <file>.py`.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
import sys
import tempfile
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import goalflight_adapter_readiness as readiness  # noqa: E402
import goalflight_dispatch as d  # noqa: E402
import goalflight_os_sandbox as sandbox  # noqa: E402

_CURSOR_REFUSED_SANDBOX_FLAGS = (
    "--os-sandbox",
    "--no-sandbox",
    "--disable-sandbox",
    "--sandbox-disable",
)


def _args(**kw):
    base = dict(agent="codex", shape="bash", read_only=False, os_sandbox=None,
                model=None, cwd="/tmp/x", prompt=None, prompt_file=None,
                ignore_git_warn=True)
    base.update(kw)
    return argparse.Namespace(**base)


def _sandbox_value(**kw) -> str:
    argv, _ = d.build_worker(_args(**kw), "/tmp/p.md", [])
    assert argv[0:2] == ["codex", "exec"], argv
    return argv[argv.index("--sandbox") + 1]


def case_resolution_precedence() -> None:
    assert d._effective_os_sandbox(_args()) == "workspace-write"
    assert d._effective_os_sandbox(_args(read_only=True)) == "read-only"
    assert d._effective_os_sandbox(_args(os_sandbox="off")) == "off"
    assert d._effective_os_sandbox(_args(os_sandbox="read-only")) == "read-only"
    assert d._effective_os_sandbox(_args(os_sandbox="workspace-write")) == "workspace-write"
    assert d._effective_read_only(_args(os_sandbox="read-only")) is True
    assert d._effective_read_only(_args(os_sandbox="off")) is False


def case_codex_sandbox_mapping() -> None:
    # Default is unchanged; every existing dispatch stays workspace-write.
    assert _sandbox_value() == "workspace-write"
    assert _sandbox_value(read_only=True) == "read-only"
    assert _sandbox_value(os_sandbox="read-only") == "read-only"
    assert _sandbox_value(os_sandbox="workspace-write") == "workspace-write"
    # off -> Seatbelt disabled via codex's sanctioned value.
    assert _sandbox_value(os_sandbox="off") == "danger-full-access"


def case_off_never_leaks_forbidden_flags() -> None:
    argv, _ = d.build_worker(_args(os_sandbox="off"), "/tmp/p.md", [])
    assert not any("dangerously" in a for a in argv), argv
    assert "--no-sandbox" not in argv, argv
    # approval posture stays intact (off is a sandbox profile, not a bypass).
    assert "approval_policy=never" in argv, argv


def case_conflict_guard() -> None:
    for bad in ("off", "workspace-write"):
        try:
            d._validate_os_sandbox_conflict(_args(read_only=True, os_sandbox=bad))
        except d.DispatchUsageError:
            pass
        else:
            raise AssertionError(f"--read-only + --os-sandbox {bad} should conflict")
    # Agreement and single-flag forms are fine.
    d._validate_os_sandbox_conflict(_args(read_only=True, os_sandbox="read-only"))
    d._validate_os_sandbox_conflict(_args(os_sandbox="off"))
    d._validate_os_sandbox_conflict(_args())


def case_off_is_logged() -> None:
    w = d._os_sandbox_warning(_args(os_sandbox="off"))
    assert w and "DISABLED" in w and "danger-full-access" in w, w
    assert d._os_sandbox_warning(_args()) is None
    # Inert --os-sandbox is a refusal, not an advisory that still launches.
    assert d._os_sandbox_warning(_args(agent="grok-code", os_sandbox="off")) is None
    try:
        d._validate_agent_os_sandbox(_args(agent="grok-code", os_sandbox="off"))
    except d.DispatchUsageError as exc:
        message = str(exc)
        assert "--os-sandbox" in message, message
        assert "--read-only" in message, message
    else:
        raise AssertionError("inert --os-sandbox for grok-code must refuse")


def case_claude_acp_read_only_fallback_notice_is_pinned() -> None:
    args = _args(agent="claude", shape="acp", read_only=True)
    warning = d._os_sandbox_warning(args)
    assert warning == (
        "SANDBOX FALLBACK: requested=read-only -> applied=off -> "
        "enforcement=acp-permissions"
    ), warning
    d._validate_agent_os_sandbox(args)
    explicit = _args(
        agent="claude", shape="acp", read_only=False, os_sandbox="read-only"
    )
    try:
        d._validate_agent_os_sandbox(explicit)
    except d.DispatchUsageError as exc:
        message = str(exc)
        assert "--os-sandbox" in message, message
        assert "--read-only" in message, message
    else:
        raise AssertionError("inert --os-sandbox on claude ACP must refuse")


def case_acp_supported_and_unrequested_warning_paths_are_unchanged() -> None:
    supported = _args(agent="codex-acp", shape="acp", read_only=True)
    unrequested = _args(agent="claude", shape="acp", read_only=False)
    assert json.dumps(d._dispatch_warnings(supported, []), sort_keys=True) == "[]"
    assert json.dumps(d._dispatch_warnings(unrequested, []), sort_keys=True) == "[]"


def _replay(**kw):
    base = dict(agent="codex", dispatch_id="dx", cwd="/tmp/x", shape="bash",
                priority="normal", billing="sub", poll_secs=2.0, max_idle_secs=600.0,
                prompt_file="/tmp/p.md", prompt=None, task_ids=[], model=None,
                read_only=False, os_sandbox=None, web_research_ok=False,
                web_qa=False,
                ignore_git_warn=False, capacity_wait_s=None, account=None,
                interactive=False, permission_mode="auto", permission_dir=None,
                permission_inline_timeout_s=None, permission_user_timeout_s=None,
                controller_pid=None)
    base.update(kw)
    return d._canonical_replay_argv(argparse.Namespace(**base), [],
                                    tail=Path("/tmp/t"), status_json=Path("/tmp/s"))


def case_profile_survives_submit_drain() -> None:
    # off must reconstruct as --os-sandbox off so a queued dispatch drains with off.
    r_off = _replay(os_sandbox="off")
    assert r_off[r_off.index("--os-sandbox") + 1] == "off", r_off
    assert "--read-only" not in r_off, r_off
    # Legacy --read-only still reconstructs as --read-only (back-compat).
    r_ro = _replay(read_only=True)
    assert "--read-only" in r_ro and "--os-sandbox" not in r_ro, r_ro
    # Default emits neither.
    r_def = _replay()
    assert "--os-sandbox" not in r_def and "--read-only" not in r_def, r_def


@contextmanager
def _force_darwin_sandbox_exec():
    """Hermetic Darwin + sandbox-exec so argv wrap is testable on Linux CI."""

    def _which(name: str) -> str | None:
        if name == "sandbox-exec":
            return "/usr/bin/sandbox-exec"
        return None

    with (
        mock.patch.object(sandbox, "os_sandbox_platform_key", return_value="darwin"),
        mock.patch.object(
            sandbox,
            "platform_supported_os_sandbox_profiles",
            return_value=["off", "read-only", "workspace-write"],
        ),
        mock.patch.object(sandbox.goalflight_compat, "is_windows", return_value=False),
        mock.patch.object(sandbox.shutil, "which", side_effect=_which),
        mock.patch.object(readiness, "os_sandbox_platform_key", return_value="darwin"),
        mock.patch.object(
            readiness,
            "platform_supported_os_sandbox_profiles",
            return_value=["off", "read-only", "workspace-write"],
        ),
    ):
        yield


def _cursor_agent_tail(argv: list[str]) -> list[str]:
    try:
        return argv[argv.index("cursor-agent") :]
    except ValueError as exc:
        raise AssertionError(f"cursor-agent missing from argv: {argv}") from exc


def case_cursor_read_only_argv_wraps_sandbox_exec_on_darwin() -> None:
    """Preset read-only uses Cursor flags; explicit OS profiles still use the runner."""
    with mock.patch.object(
        d, "_cursor_read_only_mode", return_value="ask"
    ), _force_darwin_sandbox_exec():
        for agent, model in (
            ("cursor", None),
            ("cursor", "kimi-k3-high"),
            ("cursor-agent", "kimi-k3-high"),
        ):
            args = _args(
                agent=agent,
                os_sandbox="read-only",
                cwd=str(REPO_ROOT),
                model=model,
            )
            argv, stdin_path = d.build_worker(
                args,
                "/tmp/p.md",
                [],
            )
            assert Path(argv[0]).name == "cursor-agent", (agent, model, argv)
            argv = d._wrap_worker_os_sandbox_after_isolation(argv, args)
            assert Path(argv[0]).name == "sandbox-exec", (agent, model, argv)
            assert argv[1] == "-p", (agent, model, argv)
            tail = _cursor_agent_tail(argv)
            assert tail[0] == "cursor-agent", (agent, model, argv)
            for flag in _CURSOR_REFUSED_SANDBOX_FLAGS:
                assert flag not in tail, (agent, model, flag, tail)
            assert not any("dangerously" in part for part in tail), (agent, model, tail)
            assert tail[tail.index("--mode") + 1] == "ask", tail
            assert tail[tail.index("--sandbox") + 1] == "enabled", tail
            assert not {"--force", "-f", "--yolo"}.intersection(tail), tail
            if model:
                assert tail[tail.index("--model") + 1] == model, (agent, model, tail)
            assert stdin_path == "/tmp/p.md", stdin_path

        workspace_args = _args(agent="cursor", os_sandbox="workspace-write", cwd=str(REPO_ROOT))
        workspace_argv, _ = d.build_worker(
            workspace_args,
            "/tmp/p.md",
            [],
        )
        assert Path(workspace_argv[0]).name == "cursor-agent", workspace_argv
        workspace_argv = d._wrap_worker_os_sandbox_after_isolation(workspace_argv, workspace_args)
        assert Path(workspace_argv[0]).name == "sandbox-exec", workspace_argv
        assert "--sandbox" not in _cursor_agent_tail(workspace_argv), workspace_argv

        off_argv, _ = d.build_worker(
            _args(agent="cursor", os_sandbox="off", cwd=str(REPO_ROOT)),
            "/tmp/p.md",
            [],
        )
        assert off_argv[0] == "cursor-agent", off_argv
        assert "sandbox-exec" not in off_argv[0], off_argv

        read_only_alias_args = _args(
            agent="cursor", read_only=True, os_sandbox=None, cwd=str(REPO_ROOT)
        )
        read_only_alias, _ = d.build_worker(
            read_only_alias_args,
            "/tmp/p.md",
            [],
        )
        assert Path(read_only_alias[0]).name == "cursor-agent", read_only_alias
        read_only_alias = d._wrap_worker_os_sandbox_after_isolation(read_only_alias, read_only_alias_args)
        assert Path(read_only_alias[0]).name == "sandbox-exec", read_only_alias
        read_only_tail = _cursor_agent_tail(read_only_alias)
        assert read_only_tail[read_only_tail.index("--mode") + 1] == "ask", read_only_alias
        assert read_only_tail[read_only_tail.index("--sandbox") + 1] == "enabled", read_only_alias

        raw_args = _args(
            agent="cursor", read_only=False, os_sandbox="workspace-write", cwd=str(REPO_ROOT)
        )
        raw_argv, _ = d.build_worker(
            raw_args, None, ["cursor-agent", "-p", "Inspect this workspace"]
        )
        assert raw_argv == ["cursor-agent", "-p", "Inspect this workspace"], raw_argv
        raw_argv = d._wrap_worker_os_sandbox_after_isolation(raw_argv, raw_args)
        assert Path(raw_argv[0]).name == "sandbox-exec", raw_argv
        assert _cursor_agent_tail(raw_argv)[1:] == ["-p", "Inspect this workspace"], raw_argv

        d._validate_agent_os_sandbox(
            _args(agent="cursor", shape="bash", os_sandbox="read-only", cwd=str(REPO_ROOT))
        )

        raw = ["cursor-agent", "-p", "--force", "--trust", "--output-format", "text"]
        try:
            d.build_worker(
                _args(agent="cursor", os_sandbox="read-only", cwd=str(REPO_ROOT)),
                "/tmp/p.md",
                raw,
            )
        except d.DispatchUsageError as exc:
            assert str(exc) == (
                "raw cursor argv is not allowed for read-only; use the preset"
            ), exc
        else:
            raise AssertionError("raw Cursor argv must be refused for effective read-only")


def case_cursor_read_only_argv_stays_unwrapped_off_darwin() -> None:
    """Native Cursor read-only flags stay distinct from host OS sandbox support."""
    if sandbox.os_sandbox_platform_key() == "darwin":
        return
    with mock.patch.object(d, "_cursor_read_only_mode", return_value="ask"):
        argv, _ = d.build_worker(
            _args(agent="cursor", os_sandbox="read-only", cwd=str(REPO_ROOT), model="kimi-k3-high"),
            "/tmp/p.md",
            [],
        )
    assert argv[0] == "cursor-agent", argv
    assert Path(argv[0]).name != "sandbox-exec", argv
    assert argv[argv.index("--mode") + 1] == "ask", argv
    assert argv[argv.index("--sandbox") + 1] == "enabled", argv
    assert not {"--force", "-f", "--yolo"}.intersection(argv), argv
    for flag in _CURSOR_REFUSED_SANDBOX_FLAGS:
        assert flag not in argv, (flag, argv)
    assert argv[argv.index("--model") + 1] == "kimi-k3-high", argv
    try:
        d._validate_agent_os_sandbox(
            _args(agent="cursor", shape="bash", os_sandbox="read-only", cwd=str(REPO_ROOT))
        )
    except d.UnsupportedAgentSandboxRequest as exc:
        message = str(exc)
        assert "--os-sandbox" in message, message
        assert "agent=cursor" in message, message
    else:
        raise AssertionError("cursor bash --os-sandbox read-only must refuse off Darwin")


def case_moonshot_argv_stays_unwrapped_on_darwin() -> None:
    """Kimi-via-cursor is a cursor model; moonshot agent_id stays its own path."""
    import tempfile

    with tempfile.TemporaryDirectory(prefix="gf-moonshot-argv-") as tmp:
        prompt = Path(tmp) / "p.md"
        prompt.write_text("Inspect the tree.\n", encoding="utf-8")
        with _force_darwin_sandbox_exec():
            argv, stdin_path = d.build_worker(
                _args(agent="moonshot", os_sandbox=None, cwd=str(REPO_ROOT)),
                str(prompt),
                [],
            )
        assert argv[:2] == ["/bin/sh", "-lc"], argv
        assert not any(Path(part).name == "sandbox-exec" for part in argv), argv
        assert "kimi" in argv[2], argv
        assert stdin_path is None, stdin_path
        d._validate_agent_os_sandbox(
            _args(agent="moonshot", shape="bash", os_sandbox="off", cwd=str(REPO_ROOT))
        )
        try:
            d._validate_agent_os_sandbox(
                _args(
                    agent="moonshot",
                    shape="bash",
                    os_sandbox="read-only",
                    cwd=str(REPO_ROOT),
                )
            )
        except d.UnsupportedAgentSandboxRequest as exc:
            assert "supports only --os-sandbox off" in str(exc), exc
        else:
            raise AssertionError("moonshot --os-sandbox read-only must stay refused")


def case_boundary_rejected_early_names_the_real_cause() -> None:
    """The sandbox refuses when cwd sits in its per-dispatch TMPDIR. Say so up front.

    That refusal is correct -- inside the scratch root it cannot separate "the
    workspace" from the worker's temp writes. But it used to
    surface only after a detached worker had launched and died as
    `blocked_os_sandbox`, with the reason buried in a status file.

    Two controllers independently misread that as "--os-sandbox / --read-only is
    broken for ACP shapes" and proposed rejecting those flags for ACP outright,
    which would break sandboxed ACP dispatches from ordinary worktrees. The
    trigger is the cwd LOCATION -- not the shape, not the flag. Hence the
    non-temp cases below: they are the ones a shape-based rejection would have
    broken.
    """
    repo_cwd = str(Path(__file__).resolve().parents[2])
    for shape in ("acp", "bash"):
        for profile in ("read-only", "workspace-write"):
            with mock.patch.dict(
                os.environ,
                {
                    "GOALFLIGHT_SCRATCH_DIR": "/tmp/gf-probe",
                    "TMPDIR": "/tmp/gf-probe",
                },
            ):
                try:
                    d._validate_os_sandbox_boundary(
                        _args(
                            agent="cursor",
                            shape=shape,
                            os_sandbox=profile,
                            cwd="/tmp/gf-probe",
                        )
                    )
                except d.DispatchUsageError as exc:
                    message = str(exc)
                    assert "working directory" in message, message
                    # Must name the cause and a way out, not just fail.
                    assert "temp" in message or "root" in message, message
                    assert "--os-sandbox off" in message, message
                else:
                    raise AssertionError(
                        f"cwd inside a per-dispatch TMPDIR must reject early "
                        f"({shape}/{profile})"
                    )

            d._validate_os_sandbox_boundary(
                _args(
                    agent="cursor",
                    shape=shape,
                    os_sandbox=profile,
                    cwd="/tmp/gf-probe",
                )
            )

            # A real worktree is fine for BOTH shapes -- the case a shape-based
            # rejection would have wrongly blocked.
            d._validate_os_sandbox_boundary(
                _args(agent="cursor", shape=shape, os_sandbox=profile, cwd=repo_cwd)
            )
    # The system temp directory is no longer a write grant. `off` asks for no
    # boundary, so it is never rejected there either.
    d._validate_os_sandbox_boundary(
        _args(agent="cursor", shape="acp", os_sandbox="off", cwd="/tmp/gf-probe")
    )

    # THE REGRESSION THIS GUARD ALREADY CAUSED ONCE. The first version gated on
    # the EFFECTIVE profile, which falls back to workspace-write when no flag is
    # passed -- so it rejected every dispatch from a temp cwd, including the many
    # that never asked for a sandbox and run fine without one. Two existing test
    # modules went red and it was reverted.
    #
    # Without these cases the test passes even with that regression reinstated
    # (verified: the check was blind to it). An unflagged dispatch must be
    # allowed from anywhere -- that is the common case, and refusing it is far
    # worse than the late failure this guard exists to fix.
    for shape in ("acp", "bash"):
        for cwd in ("/tmp/gf-probe", repo_cwd):
            d._validate_os_sandbox_boundary(
                _args(agent="cursor", shape=shape, os_sandbox=None,
                      read_only=False, cwd=cwd)
            )


def case_remote_ci_seatbelt_grants_requests() -> None:
    spool = Path("/var/tmp/goal-flight-remote-ci-policy-test/spool")
    requests = (spool / "requests").resolve()
    environment = {"GOALFLIGHT_REMOTE_CI_SPOOL_DIR": str(spool)}
    profile, roots = sandbox.macos_sandbox_profile(
        str(Path.home()),
        sandbox.OS_SANDBOX_WORKSPACE_WRITE,
        agent="grok",
        command="grok",
        environment=environment,
    )
    assert requests in {Path(root).resolve() for root in roots}


def case_codex_read_only_remote_ci_uses_minimal_seatbelt() -> None:
    with tempfile.TemporaryDirectory(prefix="gf-codex-seatbelt-") as raw:
        root = Path(raw)
        checkout = root / "checkout"
        checkout.mkdir()
        codex_home = root / "codex-home"
        codex_home.mkdir()
        spool = root / "spool"
        (spool / "requests").mkdir(parents=True)
        (spool / "results").mkdir()
        scratch = root / "worker-tmp"
        scratch.mkdir()
        outbox = root / "questions"
        outbox.mkdir()
        environment = {
            "CODEX_HOME": str(codex_home),
            "TMPDIR": str(scratch),
            "GOALFLIGHT_REMOTE_CI_SPOOL_DIR": str(spool),
            "GOALFLIGHT_QUESTION_OUTBOX_DIR": str(outbox),
        }
        args = _args(agent="codex", read_only=True, cwd=str(checkout))
        args._account_env = environment
        args._worktree_read_only = True

        with _force_darwin_sandbox_exec():
            argv, _stdin_path = d.build_worker(args, "/tmp/prompt.md", [])
            assert argv[argv.index("--sandbox") + 1] == "read-only", argv
            wrapped = d._wrap_worker_os_sandbox_after_isolation(
                argv, args, environment=environment,
            )

    assert Path(wrapped[0]).name == "sandbox-exec", wrapped
    assert wrapped[1] == "-p", wrapped
    codex_argv = wrapped[3:]
    assert codex_argv[0] == "codex", codex_argv
    assert "--dangerously-bypass-approvals-and-sandbox" in codex_argv, codex_argv
    assert "--sandbox" not in codex_argv, codex_argv
    assert "--add-dir" not in codex_argv, codex_argv
    assert codex_argv[codex_argv.index("-C") + 1] == str(checkout.resolve()), codex_argv


def case_codex_read_only_remote_ci_resume_keeps_cd_before_resume() -> None:
    # `codex exec resume` rejects -C after the subcommand; the wrapper must keep it on `exec`.
    with tempfile.TemporaryDirectory(prefix="gf-codex-seatbelt-resume-") as raw:
        root = Path(raw)
        checkout = root / "checkout"
        checkout.mkdir()
        codex_home = root / "codex-home"
        codex_home.mkdir()
        spool = root / "spool"
        (spool / "requests").mkdir(parents=True)
        (spool / "results").mkdir()
        scratch = root / "worker-tmp"
        scratch.mkdir()
        environment = {
            "CODEX_HOME": str(codex_home),
            "TMPDIR": str(scratch),
            "GOALFLIGHT_REMOTE_CI_SPOOL_DIR": str(spool),
        }
        args = _args(agent="codex", read_only=True, cwd=str(checkout))
        args._account_env = environment
        args._worktree_read_only = True
        resume_argv = [
            "codex", "exec", "--sandbox", "read-only", "-C", str(checkout),
            "resume", "01a1de3d-0000-7000-8000-000000000001", "-",
        ]

        with _force_darwin_sandbox_exec():
            wrapped = d._wrap_worker_os_sandbox_after_isolation(
                resume_argv, args, environment=environment,
            )

    codex_argv = wrapped[3:]
    assert codex_argv[:4] == ["codex", "exec", "-C", str(checkout.resolve())], codex_argv
    assert codex_argv.count("-C") == 1, codex_argv
    assert codex_argv.index("-C") < codex_argv.index("resume"), codex_argv
    assert codex_argv[-3:] == ["resume", "01a1de3d-0000-7000-8000-000000000001", "-"], codex_argv
    assert "--sandbox" not in codex_argv, codex_argv


def case_grok_read_only_resume_and_worktree_provision_private_tmpdir() -> None:
    from types import SimpleNamespace

    with tempfile.TemporaryDirectory(prefix="gf-grok-scratch-") as raw:
        scratch = Path(raw) / "dispatch.scratch"
        scratch.mkdir(mode=0o700)
        seat = Path(raw) / ".goal-flight" / "accounts" / "seat" / "grok"
        seat.mkdir(parents=True)
        env = {
            "HOME": str(seat),
            "GOALFLIGHT_SCRATCH_DIR": str(scratch),
            # An inherited caller path outside this dispatch must be replaced.
            "TMPDIR": str(Path(raw) / "caller-tmp"),
        }
        checked = []
        def check_then_stub(command, argv, **kwargs):
            environment = kwargs["environment"]
            roots = sandbox.macos_write_roots(
                kwargs["cwd"], "read-only", agent="grok-code",
                command=command, environment=environment,
            )
            tmp = Path(environment["TMPDIR"]).resolve()
            assert tmp.is_dir() and tmp.parent == scratch.resolve()
            assert tmp.stat().st_mode & 0o077 == 0
            assert str(tmp) in roots
            checked.append(tmp)
            return SimpleNamespace(command="sandbox-exec", args=["-p", "stub"] + argv)

        with (
            _force_darwin_sandbox_exec(),
            mock.patch.object(sandbox.Path, "home", return_value=Path(raw)),
            mock.patch.object(d, "_account_home", return_value=seat),
            mock.patch.object(sandbox, "prepare_os_sandbox_command", side_effect=check_then_stub),
        ):
            # Resume has a cached path from an earlier attempt that no longer
            # belongs to this dispatch scratch root.
            resume = _args(
                agent="grok-code", read_only=True, cwd=str(REPO_ROOT),
                account="seat", dispatch_id="resume-case", parent_dispatch_id="parent",
                _account_env=dict(env), _grok_read_only_tmpdir=env["TMPDIR"],
            )
            resumed_argv, _ = d.build_worker(resume, "/tmp/p.md", [])
            assert resumed_argv[0] == "sandbox-exec", resumed_argv

            # Explicit --worktree launches follow the same worker builder.
            worktree = _args(
                agent="grok-code", read_only=True, cwd=str(REPO_ROOT),
                account="seat", dispatch_id="worktree-case", worktree="1aec3db79",
                _account_env=dict(env),
            )
            worktree_argv, _ = d.build_worker(worktree, "/tmp/p.md", [])
            assert worktree_argv[0] == "sandbox-exec", worktree_argv

            symlink_target = scratch / "valid-target"
            symlink_target.mkdir(mode=0o700)
            symlink = scratch / "caller-link"
            symlink.symlink_to(symlink_target, target_is_directory=True)
            for index, bad_tmp in enumerate((symlink,)):
                args = _args(
                    agent="grok-code", read_only=True, cwd=str(REPO_ROOT),
                    account="seat", dispatch_id=f"symlink-{index}",
                    _account_env=dict(env), _grok_read_only_tmpdir=str(bad_tmp),
                )
                d.build_worker(args, "/tmp/p.md", [])
                assert Path(args._grok_read_only_tmpdir) != symlink_target

            for index, mode in enumerate((0o500, 0o000)):
                unusable = scratch / f"unusable-{index}"
                unusable.mkdir(mode=0o700)
                unusable.chmod(mode)
                args = _args(
                    agent="grok-code", read_only=True, cwd=str(REPO_ROOT),
                    account="seat", dispatch_id=f"mode-{index}",
                    _account_env=dict(env), _grok_read_only_tmpdir=str(unusable),
                )
                d.build_worker(args, "/tmp/p.md", [])
                assert Path(args._grok_read_only_tmpdir) != unusable

        assert len(checked) == 5, checked
        assert len(set(checked)) == 5, checked


def main() -> None:
    case_resolution_precedence()
    case_codex_sandbox_mapping()
    case_off_never_leaks_forbidden_flags()
    case_conflict_guard()
    case_off_is_logged()
    case_claude_acp_read_only_fallback_notice_is_pinned()
    case_acp_supported_and_unrequested_warning_paths_are_unchanged()
    case_profile_survives_submit_drain()
    case_cursor_read_only_argv_wraps_sandbox_exec_on_darwin()
    case_cursor_read_only_argv_stays_unwrapped_off_darwin()
    case_moonshot_argv_stays_unwrapped_on_darwin()
    case_boundary_rejected_early_names_the_real_cause()
    case_remote_ci_seatbelt_grants_requests()
    case_codex_read_only_remote_ci_uses_minimal_seatbelt()
    case_codex_read_only_remote_ci_resume_keeps_cd_before_resume()
    case_grok_read_only_resume_and_worktree_provision_private_tmpdir()
    print("test_dispatch_os_sandbox: all cases passed")


if __name__ == "__main__":
    main()


def test_all_cases() -> None:
    main()
