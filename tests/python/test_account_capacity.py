"""Hermetic account-scoped capacity and Codex account selection tests."""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import subprocess
import sys
import textwrap
import time
import unicodedata
from types import SimpleNamespace

import pytest

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_capacity as cap  # noqa: E402
import goalflight_dispatch as dispatch  # noqa: E402
import goalflight_usage as usage  # noqa: E402

_REAL_CODEX_SEAT_ADMISSION_REASON = getattr(
    dispatch, "_codex_seat_admission_reason", None
)


@pytest.fixture(autouse=True)
def _allow_accounts_without_seat_state_in_unrelated_tests(
    monkeypatch: pytest.MonkeyPatch,
):
    if _REAL_CODEX_SEAT_ADMISSION_REASON is not None:
        monkeypatch.setattr(
            dispatch, "_codex_seat_admission_reason", lambda _account: None
        )


@pytest.fixture()
def isolated_capacity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    monkeypatch.setattr(
        dispatch.goalflight_agent_limits,
        "ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR",
        None,
        raising=False,
    )
    monkeypatch.setattr(cap, "ACCOUNT_CAPS", {"codex": {"alpha": 2, "beta": 2}})
    monkeypatch.setattr(cap, "current_rate_pressure", lambda args=None: None)
    cap.save_state(
        {
            "schema": cap.SCHEMA,
            "machine_id": cap.machine_id(),
            "leases": {},
            "cooldowns": {},
        }
    )
    return tmp_path


def _args(
    *,
    account: str,
    model: str | None = None,
    max_total: int = 20,
    agent: str = "codex",
):
    return argparse.Namespace(
        agent=agent,
        account=account,
        model=model,
        dispatch_id=f"dispatch-{account}",
        prompt_id=None,
        project_root="/tmp/project",
        worker_cwd="/tmp/project",
        worktree_path=None,
        controller_pid=None,
        worker_pid=None,
        lease_id=None,
        mem_mb=1,
        agent_cap=None,
        priority="normal",
        ttl_s=600,
        ram_mb=65536,
        reserve_mb=cap.DEFAULT_RESERVE_MB,
        worst_worker_mb=cap.DEFAULT_WORST_WORKER_MB,
        hard_cap=40,
        max_total=max_total,
        rate_pressure_window_s=1,
        rate_pressure_threshold=99,
    )


def _acquire(
    account: str,
    *,
    model: str | None = None,
    max_total: int = 20,
    agent: str = "codex",
):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = cap.cmd_acquire(
            _args(account=account, model=model, max_total=max_total, agent=agent)
        )
    return rc, json.loads(out.getvalue())


def test_reserved_lease_rebind_moves_one_account_attribution(isolated_capacity):
    rc, payload = _acquire("alpha")
    assert rc == 0, payload
    lease_id = payload["lease"]["lease_id"]

    assert cap.rebind_capacity_lease_account(lease_id, "beta") is True

    lease = cap.load_state()["leases"][lease_id]
    assert lease["account"] == "beta"
    rows = cap.account_capacity_rows(cap.active_leases(cap.load_state()))
    assert rows["codex/alpha"]["active_weight"] == 0.0
    assert rows["codex/beta"]["active_weight"] == 1.0

    assert cap.mark_lease_spawning(lease_id) is True
    assert cap.rebind_capacity_lease_account(lease_id, "alpha") is False


def test_accounts_fill_independently_and_machine_ceiling_still_binds(isolated_capacity):
    cap.ACCOUNT_CAPS["codex"] = {"alpha": 30, "beta": 30}
    for index in range(30):
        rc, payload = _acquire("alpha", max_total=100)
        assert rc == 0, payload
    for index in range(30):
        rc, payload = _acquire("beta", max_total=100)
        assert rc == 0, payload
    rc, payload = _acquire("alpha", max_total=100)
    assert rc == 2 and payload["reason"] == "account_worker_cap", payload

    cap.ACCOUNT_CAPS["codex"] = {"alpha": 30, "beta": 30}
    cap.save_state(
        {
            "schema": cap.SCHEMA,
            "machine_id": cap.machine_id(),
            "leases": {},
            "cooldowns": {},
        }
    )
    assert _acquire("alpha", max_total=2)[0] == 0
    assert _acquire("beta", max_total=2)[0] == 0
    rc, payload = _acquire("alpha", max_total=2)
    assert rc == 2 and payload["reason"] == "machine_worker_cap", payload


def test_grok_accounts_fill_independently_to_default_account_cap(isolated_capacity):
    cap.ACCOUNT_CAPS["grok"] = {"default": 50}
    assert cap.account_cap("grok", "alpha") == 50
    assert cap.account_cap("grok", "beta") == 50
    for account in ("alpha", "beta"):
        for _ in range(50):
            rc, payload = _acquire(account, max_total=200, agent="grok-code")
            assert rc == 0, (account, payload)
    rc, payload = _acquire("alpha", max_total=200, agent="grok-research")
    assert rc == 2 and payload["reason"] == "account_worker_cap", payload


def test_zero_cap_account_blocks_budget_and_acquire_without_releasing_live_lease(
    isolated_capacity,
):
    cap.ACCOUNT_CAPS["codex"] = {"disabled": 1}
    rc, first = _acquire("disabled")
    assert rc == 0, first
    lease_id = first["lease"]["lease_id"]

    cap.ACCOUNT_CAPS["codex"]["disabled"] = 0
    budget = cap.launch_slot_budget("codex", account="disabled")
    assert budget["account_remaining"] == 0
    assert budget["by_account"]["codex/disabled"]["cap"] == 0

    args = _args(account="disabled")
    args.agent_cap = 100
    args.priority = "critical"
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        rc = cap.cmd_acquire(args)
    refused = json.loads(output.getvalue())
    assert rc == 2
    assert refused["reason"] == "account_out_of_rotation"
    assert refused["account_cap"] == 0
    assert cap.load_state()["leases"][lease_id]["state"] == "active"


def test_model_weights_sum_against_account_cap(isolated_capacity, monkeypatch):
    cap.ACCOUNT_CAPS["codex"] = {"alpha": 1}
    monkeypatch.setattr(
        cap,
        "model_weight",
        lambda vendor, model: 0.25 if model == "gpt-5.6-luna" else 1.0,
    )
    for index in range(4):
        rc, payload = _acquire("alpha", model="gpt-5.6-luna")
        assert rc == 0, (index, payload)
    rc, payload = _acquire("alpha", model="gpt-5.6-luna")
    assert rc == 2 and payload["active_weight"] == 1.0, payload


def test_non_finite_lease_weight_defaults_to_one(isolated_capacity):
    assert cap._lease_weight({"capacity_weight": float("inf")}) == 1.0
    assert cap._lease_weight({"capacity_weight": "NaN"}) == 1.0


def test_legacy_vendor_lease_uses_ledger_account_for_capacity(isolated_capacity, monkeypatch):
    legacy_lease = {
        "dispatch_id": "legacy-alpha",
        "agent": "codex",
        "state": "active",
        "capacity_weight": 1.0,
    }
    monkeypatch.setattr(
        cap,
        "_dispatch_record_for_lease",
        lambda lease: {"effective_account": "alpha"}
        if lease is legacy_lease
        else None,
    )
    rows = cap.account_capacity_rows([legacy_lease])
    assert rows["codex/alpha"]["active"] == 1
    assert rows["codex/alpha"]["active_weight"] == 1.0
    assert "codex/default" not in rows


def test_legacy_grok_lease_migrates_once_to_ledger_account(isolated_capacity, monkeypatch):
    cap.ACCOUNT_CAPS["grok"] = {"default": 50}
    legacy_lease = {
        "dispatch_id": "legacy-grok-alpha",
        "agent": "grok-code",
        "state": "active",
        "capacity_weight": 1.0,
    }
    monkeypatch.setattr(
        cap,
        "_dispatch_record_for_lease",
        lambda lease: {"effective_account": "alpha"}
        if lease is legacy_lease
        else None,
    )
    rows = cap.account_capacity_rows([legacy_lease])
    assert rows["grok/alpha"]["active"] == 1
    assert rows["grok/alpha"]["active_weight"] == 1.0
    assert rows["grok/alpha"]["cap"] == 50
    assert "grok/default" not in rows


def test_account_cooldown_does_not_block_sibling(isolated_capacity):
    with cap.StateLock():
        state = cap.load_state()
        state["cooldowns"]["codex/alpha"] = {
            "agent": "codex",
            "account": "alpha",
            "reason": "walled",
            "until": cap.iso(cap.utc_now() + dt.timedelta(hours=1)),
        }
        cap.save_state(state)
    rc, payload = _acquire("alpha")
    assert rc == 2 and payload["reason"] == "cooldown:walled", payload
    rc, payload = _acquire("beta")
    assert rc == 0, payload


def test_walled_account_does_not_block_healthy_account(monkeypatch):
    monkeypatch.setattr(dispatch, "_configured_account_names", lambda engine: ["walled", "healthy"])
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [
            _codex_probe_row("walled", "0%", state="walled"),
            _codex_probe_row("healthy", "80%"),
        ],
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_says_usable",
        lambda account, **kwargs: account == "healthy",
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda *args, **kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {"codex/healthy": {"active_weight": 0, "cap": 30}},
        },
    )
    selected, rejected = dispatch.select_codex_account()
    assert selected == "healthy"
    assert rejected == [{"account": "walled", "reason": "walled or quota-blocked"}]


def test_auth_broken_account_is_skipped_for_healthy_account(
    isolated_capacity, monkeypatch
):
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: ["broken", "healthy"]
    )
    rows = [
        _codex_probe_row("broken", "90%", state="auth_broken"),
        _codex_probe_row("healthy", "80%"),
    ]
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_rows", lambda *_args, **_kwargs: rows
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _engine, *, account, **_kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{account}": {"active_weight": 0, "cap": 30}},
        },
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "healthy"
    assert rejected == [{"account": "broken", "reason": "authentication is broken"}]


def _codex_probe_row(
    account: str,
    remaining: str,
    *,
    state: str = "reported",
    weekly_used_percent: float | None = None,
    observed_at: float | None = None,
) -> dict:
    row = {
        "provider": "codex",
        "account": account,
        "remaining": remaining,
        "reset_at": "2030-01-02T03:04:05Z",
        "flags": ["walled"] if state == "walled" else [],
        "evidence": {"probe": {"state": state}},
    }
    row["evidence"]["probe"]["observed_at"] = (
        time.time() if observed_at is None else observed_at
    )
    if weekly_used_percent is not None:
        row["weekly_used_percent"] = weekly_used_percent
    return row


def _mock_codex_selection(
    monkeypatch: pytest.MonkeyPatch,
    accounts: list[str],
    rows: list[dict],
    *,
    live_counts: dict[str, int] | None = None,
) -> None:
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: accounts
    )
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_rows", lambda *_args, **_kwargs: rows
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *_a, **_k: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _engine, *, account, **_kwargs: {
            "unreadable": False,
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{account}": {"active_weight": 0, "cap": 30}},
        },
    )
    active = live_counts or {}
    monkeypatch.setattr(
        dispatch,
        "_account_live_counts",
        lambda _engine: active,
    )


def _mock_grok_seat_state(monkeypatch, seats: dict[str, dict]) -> None:
    import grok_seats

    monkeypatch.setattr(
        grok_seats,
        "load_states",
        lambda: {"version": 1, "updated_at": time.time(), "seats": seats},
    )
    monkeypatch.setattr(
        grok_seats,
        "select_seat",
        lambda **kwargs: next(
            (
                account
                for account in seats
                if account not in (kwargs.get("exclude") or set())
            ),
            None,
        ),
    )
    monkeypatch.setattr(dispatch, "_account_live_counts", lambda _engine: {})
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *_a, **_k: False)


def test_account_live_counts_reads_active_leases_without_pruning(
    monkeypatch: pytest.MonkeyPatch,
):
    capacity = dispatch.goalflight_capacity
    state = {
        "leases": {
            "codex-a": {"state": "active", "agent": "codex", "account": "A"},
            "codex-b": {
                "state": "active",
                "agent": "codex",
                "effective_account": "B",
            },
            "grok-a": {"state": "active", "agent": "grok", "account": "A"},
            "done": {"state": "released", "agent": "codex", "account": "A"},
        }
    }

    monkeypatch.setattr(
        capacity,
        "StateLock",
        lambda **_kwargs: (_ for _ in ()).throw(AssertionError("live counts must not lock")),
    )
    monkeypatch.setattr(capacity, "load_state", lambda: state)
    monkeypatch.setattr(
        capacity,
        "_lease_account",
        lambda lease: lease.get("account") or lease.get("effective_account") or "default",
    )
    monkeypatch.setattr(
        capacity,
        "account_capacity_status",
        lambda: (_ for _ in ()).throw(AssertionError("status must not be used")),
    )
    monkeypatch.setattr(
        capacity,
        "prune_state",
        lambda *_args: (_ for _ in ()).throw(AssertionError("state must not be pruned")),
    )

    assert dispatch._account_live_counts("codex") == {"A": 1, "B": 1}


def test_account_live_count_read_failure_falls_back_silently(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    def fail_load():
        raise dispatch.goalflight_capacity.CapacityStateUnreadable(
            "capacity state corrupt"
        )

    monkeypatch.setattr(dispatch.goalflight_capacity, "load_state", fail_load)

    assert dispatch._account_live_counts("codex") == {}
    assert capsys.readouterr().err == ""


def test_pinned_codex_probe_uses_seat_reader_and_usage_timeout(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    args_path = tmp_path / "reader-args.json"
    reader = tmp_path / "codex_usage.py"
    reader.write_text(
        textwrap.dedent(
            """\
            import argparse
            import json
            import os
            import sys
            import time

            seats = ["target-seat", "seat-b", "seat-c", "seat-d", "seat-e"]
            parser = argparse.ArgumentParser()
            parser.add_argument("--json", action="store_true")
            parser.add_argument("--seat")
            args = parser.parse_args()
            with open(os.environ["FAKE_CODEX_ARGS_PATH"], "w", encoding="utf-8") as out:
                json.dump(sys.argv[1:], out)
            selected = [args.seat] if args.seat else seats
            records = []
            for seat in selected:
                time.sleep(2)
                records.append({
                    "seat": seat,
                    "used_percent": 57,
                    "reset_at": "2030-01-02T03:04:05Z",
                    "source": "fake",
                    "ok": True,
                })
            print(json.dumps(records))
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("FAKE_CODEX_ARGS_PATH", str(args_path))

    real_collect_usage = usage.collect_usage
    timeouts: list[float] = []

    def collect_from_fake_reader(*, timeout_s, reader_specs, ledger_records):
        timeouts.append(timeout_s)
        return real_collect_usage(
            readers_dir=tmp_path,
            timeout_s=timeout_s,
            reader_specs=reader_specs,
            ledger_records=ledger_records,
        )

    monkeypatch.setattr(usage, "collect_usage", collect_from_fake_reader)
    started = time.monotonic()
    dispatch._refuse_walled_codex_account("target-seat")
    elapsed = time.monotonic() - started

    assert timeouts == [usage.DEFAULT_TIMEOUT_S]
    assert timeouts[0] == 20.0
    assert json.loads(args_path.read_text(encoding="utf-8")) == [
        "--json",
        "--seat",
        "target-seat",
    ]
    assert elapsed < usage.DEFAULT_TIMEOUT_S


def test_stale_codex_probe_is_unknown_and_not_selected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 2_000_000_000.0
    stale = _codex_probe_row(
        "stale", "95%", observed_at=now - dispatch.CODEX_USAGE_PROBE_MAX_AGE_S - 1
    )
    future = _codex_probe_row(
        "future", "90%", observed_at=now + dispatch.CODEX_USAGE_PROBE_FUTURE_SKEW_S + 1
    )
    fresh = _codex_probe_row("fresh", "40%", observed_at=now)
    monkeypatch.setattr(dispatch.time, "time", lambda: now)
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda engine: ["stale", "future", "fresh"]
    )
    probe_calls: list[None] = []

    def probe_rows(*_args, **_kwargs):
        probe_calls.append(None)
        return [stale, future, fresh]

    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        probe_rows,
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _agent, *, account, **_kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{account}": {"active_weight": 0, "cap": 30}},
        },
    )

    assert dispatch._codex_usage_probe_says_usable("stale", rows=[stale], now=now) is None
    assert dispatch._codex_usage_probe_says_usable("future", rows=[future], now=now) is None
    selected, rejected = dispatch.select_codex_account()

    assert selected == "fresh"
    assert rejected == [
        {"account": "stale", "reason": "health probe unknown"},
        {"account": "future", "reason": "health probe unknown"},
    ]
    assert len(probe_calls) == 2


def test_pinned_codex_dispatch_refuses_walled_account_with_reset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    account_home = tmp_path / ".goal-flight" / "accounts" / "walled" / "codex"
    account_home.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [_codex_probe_row("walled", "0%", state="walled")],
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)

    with pytest.raises(
        dispatch.DispatchUsageError,
        match=(
            r"walled.*condition=walled; elapsed=0\.00s, budget=20\.00s"
            r".*2030-01-02T03:04:05"
        ),
    ):
        dispatch._resolve_account_env(
            SimpleNamespace(agent="codex", account="walled", model=None)
        )


def test_pinned_codex_dispatch_refuses_unknown_health(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    account_home = tmp_path / ".goal-flight" / "accounts" / "unknown" / "codex"
    account_home.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [_codex_probe_row("unknown", "unknown")],
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)

    with pytest.raises(
        dispatch.DispatchUsageError,
        match=(
            r"unknown.*health probe unknown or stale "
            r"\(condition=unusable row \(remaining=unknown\); "
            r"elapsed=0\.00s, budget=40\.00s; refresh attempted\)"
        ),
    ):
        dispatch._resolve_account_env(
            SimpleNamespace(agent="codex", account="unknown", model=None)
        )


@pytest.mark.parametrize(
    "seat_reason",
    ["seat daemon cooldown", "seat daemon reports quota exhausted"],
)
def test_pinned_codex_dispatch_refuses_seat_cooldown_and_quota_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    seat_reason: str,
) -> None:
    monkeypatch.setattr(dispatch, "_warn_codex_pin_reset_order", lambda *_args: None)
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=lambda *_args, **_kwargs: None),
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_admission_reason",
        lambda _account: seat_reason,
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: pytest.fail("seat refusal must precede usage probe"),
    )

    with pytest.raises(dispatch.DispatchUsageError, match=seat_reason):
        dispatch._pre_resolve_pinned_codex_account(
            SimpleNamespace(agent="codex", account="cooling", model=None),
            project_root=tmp_path,
            dispatch_id="pinned-seat-refusal",
        )


def test_pinned_codex_probe_diagnostic_conditions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 2_000_000_000.0
    monkeypatch.setattr(dispatch.time, "time", lambda: now)
    timeout_row = {
        "provider": "codex",
        "account": None,
        "remaining": "timed out",
        "flags": ["timeout"],
        "evidence": {"probe": {"state": "timed_out"}},
    }
    stale_row = _codex_probe_row(
        "target-seat",
        "43%",
        observed_at=now - dispatch.CODEX_USAGE_PROBE_MAX_AGE_S - 12.5,
    )
    for expected, rows in (
        ("timeout", [timeout_row]),
        ("no row", []),
        ("stale row (age 312.5s)", [stale_row]),
    ):
        with pytest.raises(dispatch.DispatchUsageError) as exc:
            dispatch._refuse_walled_codex_account("target-seat", usage_rows=rows)
        assert f"condition={expected}" in str(exc.value)
        assert "elapsed=0.00s, budget=20.00s" in str(exc.value)


def test_pinned_codex_resume_refuses_walled_account_with_reset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [_codex_probe_row("walled", "0%", state="walled")],
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch,
        "resolve_codex_home",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("walled resume must refuse before home resolution")
        ),
    )

    with pytest.raises(
        dispatch.DispatchUsageError,
        match=r"walled.*walled.*2030-01-02T03:04:05",
    ):
        dispatch._preflight_codex_resume_account(
            SimpleNamespace(account="walled"),
            project_root=tmp_path,
            dispatch_id="resume-walled",
        )


@pytest.mark.parametrize("walled", [False, True])
def test_occupied_worktree_codex_pin_allows_unknown_but_not_wall(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    walled: bool,
) -> None:
    account = "occupied-seat"
    probe_rows = (
        [_codex_probe_row(account, "0%", state="walled")]
        if walled
        else []
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: probe_rows,
    )
    monkeypatch.setattr(
        dispatch, "_codex_seat_admission_reason", lambda _account: None
    )
    monkeypatch.setattr(
        dispatch, "_account_quota_blocked", lambda *_args, **_kwargs: False
    )
    home = tmp_path / "occupied-home"
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=lambda *_args, **_kwargs: (str(home), account),
            cleanup_dispatch_home=lambda *_args: None,
        ),
    )
    monkeypatch.setattr(dispatch, "_warn_codex_pin_reset_order", lambda *_args: None)
    args = SimpleNamespace(
        agent="codex",
        account=account,
        model=None,
        occupied_worktree_forced=True,
    )

    if walled:
        with pytest.raises(dispatch.DispatchUsageError, match="quota-walled"):
            dispatch._pre_resolve_pinned_codex_account(
                args, project_root=tmp_path, dispatch_id="occupied-walled"
            )
    else:
        dispatch._pre_resolve_pinned_codex_account(
            args, project_root=tmp_path, dispatch_id="occupied-unknown"
        )
        assert args._codex_pre_resolved_account == account


def test_resolve_codex_home_allows_unknown_override_but_refuses_known_wall(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    account = "occupied-seat"
    home = tmp_path / "occupied-home"
    home.mkdir()
    monkeypatch.setattr(dispatch, "_codex_seat_admission_reason", lambda _account: None)
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=lambda *_args: (str(home), account)
        ),
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *_a, **_k: False)
    monkeypatch.setattr(dispatch, "_codex_usage_probe_rows", lambda *_a, **_k: [])

    assert dispatch.resolve_codex_home(
        tmp_path,
        account,
        "occupied-unknown",
        allow_unknown_explicit=True,
    ) == (str(home), account)

    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_a, **_k: [_codex_probe_row(account, "0%", state="walled")],
    )
    with pytest.raises(dispatch.DispatchUsageError, match="quota-walled"):
        dispatch.resolve_codex_home(
            tmp_path,
            account,
            "occupied-walled",
            allow_unknown_explicit=True,
        )


def test_same_account_canonical_resume_refuses_wall(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    account = "resume-seat"
    canonical_home = tmp_path / "canonical-home"
    seat_checks: list[str] = []
    monkeypatch.setattr(dispatch, "_warn_codex_pin_reset_order", lambda *_args: None)
    monkeypatch.setattr(
        dispatch,
        "_find_dispatch_record",
        lambda _dispatch_id: {
            "effective_account": account,
            "codex_home": str(canonical_home),
        },
    )
    monkeypatch.setattr(
        dispatch.goalflight_codex_sessions,
        "canonical_account_home",
        lambda _account: canonical_home,
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_admission_reason",
        lambda checked: seat_checks.append(checked) or None,
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [_codex_probe_row(account, "0%", state="walled")],
    )
    monkeypatch.setattr(
        dispatch, "_account_quota_blocked", lambda *_args, **_kwargs: False
    )
    args = SimpleNamespace(
        agent="codex",
        account=account,
        model=None,
        parent_dispatch_id="parent-dispatch",
    )

    with pytest.raises(dispatch.DispatchUsageError, match="quota-walled"):
        dispatch._pre_resolve_pinned_codex_account(
            args, project_root=tmp_path, dispatch_id="same-account-resume"
        )
    assert seat_checks == [account]


def test_walled_grok_account_does_not_block_healthy_account(monkeypatch):
    import grok_seats

    calls: list[set[str] | None] = []

    def select_seat(*, exclude=None):
        calls.append(exclude)
        return "healthy" if exclude == {"walled"} else "walled"

    monkeypatch.setattr(grok_seats, "select_seat", select_seat)
    monkeypatch.setattr(grok_seats, "load_states", lambda: None)
    monkeypatch.setattr(
        dispatch, "_account_quota_blocked", lambda *args, **kwargs: False
    )
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _agent, *, account, **_kwargs: {
            "unreadable": False,
            "account_remaining": 0 if account == "walled" else 50,
            "request_weight": 1.0,
            "by_account": {},
        },
    )

    selected = dispatch.grok_selected_account(
        SimpleNamespace(agent="grok-code", account=None, model=None)
    )
    assert selected == "healthy"
    assert calls == [None, {"walled"}]


def test_resume_resolution_uses_healthy_account_without_claiming_walled_one(monkeypatch, tmp_path):
    calls: list[str | None] = []
    home = tmp_path / "dispatch-home"
    home.mkdir()
    (home / "sessions").mkdir()
    monkeypatch.setattr(dispatch, "_configured_account_names", lambda engine: ["walled", "healthy"])
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [
            _codex_probe_row("walled", "0%", state="walled"),
            _codex_probe_row("healthy", "80%"),
        ],
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_says_usable",
        lambda account, **kwargs: account == "healthy",
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda *args, **kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {"codex/healthy": {"active_weight": 0, "cap": 30}},
        },
    )

    def resolve(_project_root, account, _dispatch_id):
        calls.append(account)
        return (str(home), account) if account == "healthy" else (None, None)

    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: type("API", (), {"resolve_codex_seat": staticmethod(resolve)})(),
    )
    resolved = dispatch.resolve_codex_home(tmp_path, None, "resume-child")
    assert resolved == (str(home), "healthy")
    assert calls == ["healthy"]


def test_codex_snapshot_failure_fails_over_and_cools_failed_account(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str | None] = []
    home = tmp_path / "resolved-home"
    home.mkdir()
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: ["broken", "healthy"]
    )
    rows = [
        _codex_probe_row("broken", "95%"),
        _codex_probe_row("healthy", "70%"),
    ]
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_rows", lambda *_args, **_kwargs: rows
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_says_usable",
        lambda account, **_kwargs: account in {"broken", "healthy"},
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *_a, **_k: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _agent, *, account, **_kwargs: {
            "unreadable": False,
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{account}": {"active_weight": 0, "cap": 30}},
        },
    )

    def resolve(_project_root, account, _dispatch_id):
        calls.append(account)
        if account == "broken":
            raise ValueError("short access horizon")
        return (str(home), account) if account == "healthy" else (None, None)

    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve),
    )

    resolved = dispatch.resolve_codex_home(tmp_path, None, "resume-child")

    assert resolved == (str(home), "healthy")
    assert calls == ["broken", "healthy"]
    selected, rejected = dispatch.select_codex_account()
    assert selected == "healthy"
    assert any(
        row["account"] == "broken" and "cooldown" in row["reason"]
        for row in rejected
    )
    cooldown = cap.load_state()["cooldowns"]["codex/broken"]
    assert cooldown["reason"] == "account_snapshot_build_failed"
    assert cap.parse_iso(cooldown["until"]) > cap.utc_now()


def test_grok_auto_selection_prefers_the_account_needing_quota_soonest(
    monkeypatch: pytest.MonkeyPatch,
):
    now = time.time()
    _mock_grok_seat_state(
        monkeypatch,
        {
            "A": {
                "ok": True,
                "probe_state": "usable",
                "auth_state": "valid",
                "used_percent": 60.0,
                "reset_at": now + 5 * 86400,
            },
            "B": {
                "ok": True,
                "probe_state": "usable",
                "auth_state": "valid",
                "used_percent": 85.0,
                "reset_at": now + 0.3 * 86400,
            },
        },
    )
    monkeypatch.setattr(
        dispatch, "_grok_account_admission_reason", lambda *_a, **_k: None
    )

    assert dispatch._select_healthy_grok_account() == "B"


def test_grok_auto_selection_skips_refused_near_reset_account(
    monkeypatch: pytest.MonkeyPatch,
):
    now = time.time()
    _mock_grok_seat_state(
        monkeypatch,
        {
            "near": {
                "ok": True,
                "probe_state": "usable",
                "auth_state": "valid",
                "used_percent": 95.0,
                "reset_at": now + 0.01 * 86400,
            },
            "next": {
                "ok": True,
                "probe_state": "usable",
                "auth_state": "valid",
                "used_percent": 85.0,
                "reset_at": now + 0.3 * 86400,
            },
            "headroom": {
                "ok": True,
                "probe_state": "usable",
                "auth_state": "valid",
                "used_percent": 60.0,
                "reset_at": now + 5 * 86400,
            },
        },
    )
    monkeypatch.setattr(
        dispatch,
        "_grok_account_admission_reason",
        lambda account, **_kwargs: "capacity 0/0 weight" if account == "near" else None,
    )

    assert dispatch._select_healthy_grok_account() == "next"


def test_grok_auto_selection_skips_zero_cap_account(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch
):
    import grok_seats

    loaded_caps = {}
    dispatch.goalflight_agent_limits._merge_account_caps(
        loaded_caps, {"grok": {"disabled": 0, "healthy": 3}}
    )
    monkeypatch.setattr(cap, "ACCOUNT_CAPS", loaded_caps)
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *a, **k: False)

    def select_seat(*, exclude=None, **_kwargs):
        excluded = exclude or set()
        return "healthy" if "disabled" in excluded else "disabled"

    monkeypatch.setattr(grok_seats, "select_seat", select_seat)
    monkeypatch.setattr(grok_seats, "load_states", lambda: None)
    assert dispatch._select_healthy_grok_account() == "healthy"


def test_codex_auto_selection_skips_zero_cap_account(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch
):
    loaded_caps = {}
    dispatch.goalflight_agent_limits._merge_account_caps(
        loaded_caps, {"codex": {"disabled": 0, "healthy": 3}}
    )
    monkeypatch.setattr(cap, "ACCOUNT_CAPS", loaded_caps)
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: ["disabled", "healthy"]
    )
    monkeypatch.setattr(dispatch, "_codex_usage_probe_rows", lambda **_kwargs: [])
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_says_usable", lambda *_a, **_k: True
    )
    monkeypatch.setattr(dispatch, "_codex_account_headroom", lambda *_a, **_k: 50)
    monkeypatch.setattr(
        dispatch, "_codex_weekly_resume_reserve_reason", lambda *_a, **_k: None
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *a, **k: False)

    selected, rejected = dispatch.select_codex_account()
    assert selected == "healthy"
    assert rejected == [{"account": "disabled", "reason": "capacity 0.0/0 weight"}]


def test_explicit_dispatch_refuses_zero_cap_with_local_conf_reason(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    conf = tmp_path / "capacity.local.json"
    conf.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(conf))
    cap.ACCOUNT_CAPS["grok"] = {"disabled": 0}

    with pytest.raises(dispatch.DispatchUsageError) as exc:
        dispatch._resolve_account_env(
            SimpleNamespace(agent="grok-code", account="disabled", model=None)
        )
    assert "disabled" in str(exc.value)
    assert "cap=0" in str(exc.value)
    assert str(conf) in str(exc.value)


def test_codex_resume_refuses_zero_cap_before_home_resolution(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    conf = tmp_path / "capacity.local.json"
    conf.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(conf))
    cap.ACCOUNT_CAPS["codex"] = {"disabled": 0}
    monkeypatch.setattr(
        dispatch,
        "resolve_codex_home",
        lambda *_a, **_k: pytest.fail("out-of-rotation resume must refuse first"),
    )

    with pytest.raises(dispatch.DispatchUsageError) as exc:
        dispatch._preflight_codex_resume_account(
            SimpleNamespace(account="disabled"),
            project_root=tmp_path,
            dispatch_id="resume-disabled",
        )
    assert "resume refused" in str(exc.value)
    assert "cap=0" in str(exc.value)
    assert str(conf) in str(exc.value)


def test_selection_and_usage_report_seatd_refusal(
    isolated_capacity, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    assert _REAL_CODEX_SEAT_ADMISSION_REASON is not None
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_admission_reason",
        _REAL_CODEX_SEAT_ADMISSION_REASON,
    )
    state_dir = tmp_path / "codex-state"
    state_dir.mkdir(exist_ok=True)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(state_dir))
    (state_dir / "codex-seat-states.json").write_text(
        json.dumps(
            {
                "version": 1,
                "updated_at": time.time(),
                "seats": {
                    "healthy": {
                        "healthy": True,
                        "worst_used": 20,
                        "access_exp": "2030-01-02T03:04:05Z",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    (state_dir / "codex-seatd.log").write_text(
        "codex-seatd: managed-seat-refused-host-grant "
        "seat=refused reason=same-account-id\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: ["refused", "healthy"]
    )
    rows = [_codex_probe_row("refused", "95%"), _codex_probe_row("healthy", "70%")]
    monkeypatch.setattr(dispatch, "_codex_usage_probe_rows", lambda *_a, **_k: rows)
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *_a, **_k: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda _engine, *, account, **_kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{account}": {"active_weight": 0, "cap": 30}},
        },
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "healthy"
    assert rejected == [
        {
            "account": "refused",
            "reason": "seatd: not published by seat daemon "
            "(managed-seat-refused-host-grant: same-account-id)",
        }
    ]

    monkeypatch.setattr(
        usage,
        "run_reader",
        lambda *_a, **_k: [_codex_probe_row("refused", "95%")],
    )
    usage_rows = usage.collect_usage(
        reader_specs=(usage.ReaderSpec("codex", "codex", "unused.py"),),
        ledger_records=[],
    )
    assert "seatd" not in usage_rows[0]["evidence"]
    assert "same-account-id" in usage.render_table(usage_rows)


def test_codex_selection_uses_most_measured_headroom(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        dispatch,
        "_configured_account_names",
        lambda engine: ["unknown", "alpha", "beta"],
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [
            _codex_probe_row("unknown", "unknown"),
            _codex_probe_row("alpha", "20%"),
            _codex_probe_row("beta", "80%"),
        ],
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda *args, **kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{kwargs['account']}": {"active_weight": 0, "cap": 30}},
        },
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "beta"
    assert rejected == [{"account": "unknown", "reason": "health probe unknown"}]


def test_codex_selection_prefers_the_binding_window_that_resets_soonest(
    monkeypatch: pytest.MonkeyPatch,
):
    now = time.time()
    account_a = _codex_probe_row("A", "40%", weekly_used_percent=60)
    account_b = _codex_probe_row("B", "15%", weekly_used_percent=85)
    account_a["reset_at"] = now + 5 * 86400
    account_b["reset_at"] = now + 0.3 * 86400
    _mock_codex_selection(monkeypatch, ["A", "B"], [account_a, account_b])

    selected, rejected = dispatch.select_codex_account()

    assert selected == "B"
    assert rejected == []


def test_codex_selection_skips_refused_near_reset_account_then_uses_need(
    monkeypatch: pytest.MonkeyPatch,
):
    now = time.time()
    near = _codex_probe_row("near", "5%", weekly_used_percent=95)
    next_by_need = _codex_probe_row("next", "15%", weekly_used_percent=85)
    most_headroom = _codex_probe_row("headroom", "40%", weekly_used_percent=60)
    near["reset_at"] = now + 0.01 * 86400
    next_by_need["reset_at"] = now + 0.3 * 86400
    most_headroom["reset_at"] = now + 5 * 86400
    _mock_codex_selection(
        monkeypatch,
        ["near", "next", "headroom"],
        [near, next_by_need, most_headroom],
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "next"
    assert rejected == [{"account": "near", "reason": "weekly resume reserve"}]


def test_codex_selection_never_uses_an_exhausted_secondary_window(
    monkeypatch: pytest.MonkeyPatch,
):
    now = time.time()
    exhausted = usage.normalize_payload(
        usage.ReaderSpec("codex", "codex", "codex_usage.py"),
        [
            {
                "seat": "secondary-exhausted",
                "used_percent": 26,
                "primary_used_percent": 26,
                "secondary_used_percent": 100,
                "reset_at": now + 0.01 * 86400,
                "secondary_reset_at": now + 6 * 86400,
                "ok": True,
            }
        ],
        now=now,
    )[0]
    exhausted["evidence"] = {
        "probe": {"state": "walled", "observed_at": now}
    }
    healthy = _codex_probe_row("healthy", "40%")
    healthy["reset_at"] = now + 5 * 86400
    _mock_codex_selection(
        monkeypatch,
        ["secondary-exhausted", "healthy"],
        [exhausted, healthy],
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "healthy"
    assert rejected == [
        {
            "account": "secondary-exhausted",
            "reason": "walled or quota-blocked",
        }
    ]


def test_primary_window_reserve_does_not_refuse_codex_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    primary_tight = _codex_probe_row(
        "primary-tight", "8%", weekly_used_percent=40
    )
    primary_tight.update(
        used="92%",
        primary_used_percent=92,
        primary_reset_at=time.time() + 5 * 3600,
    )
    _mock_codex_selection(monkeypatch, ["primary-tight"], [primary_tight])

    selected, rejected = dispatch.select_codex_account()

    assert selected == "primary-tight"
    assert rejected == []

    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_rows", lambda *_args, **_kwargs: [primary_tight]
    )
    args = SimpleNamespace(agent="codex", account="primary-tight", model=None)
    assert (
        dispatch.revalidate_codex_account_after_capacity(
            args,
            project_root=tmp_path,
            dispatch_id="primary-tight-pinned",
        )
        == "primary-tight"
    )


def test_pinned_codex_account_warns_when_another_account_ranks_first(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    now = time.time()
    monkeypatch.setattr(
        dispatch, "_configured_account_names", lambda _engine: ["A", "B"]
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_state_payload",
        lambda: {
            "version": 1,
            "updated_at": now,
            "seats": {
                "A": {
                    "healthy": True,
                    "used_percent": 60,
                    "reset_at": now + 5 * 86400,
                },
                "B": {
                    "healthy": True,
                    "used_percent": 85,
                    "reset_at": now + 0.3 * 86400,
                },
            },
        },
    )
    monkeypatch.setattr(dispatch, "_account_live_counts", lambda _engine: {})

    def unexpected_capacity_check(*_args, **_kwargs):
        raise AssertionError("pin advisory must not repeat capacity admission")

    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        unexpected_capacity_check,
    )
    monkeypatch.setattr(
        dispatch,
        "resolve_codex_home",
        lambda *_args, **_kwargs: (str(tmp_path), "A"),
    )
    args = SimpleNamespace(agent="codex", account="A", model=None)

    dispatch._pre_resolve_pinned_codex_account(
        args, project_root=tmp_path, dispatch_id="pinned-order"
    )

    assert args._codex_pre_resolved_account == "A"
    assert "account A ranks 2/2 by reset urgency; B needs it most" in capsys.readouterr().err

    resume_args = SimpleNamespace(
        agent="codex",
        account="A",
        model=None,
        _codex_resume_pre_resolved={"account": "A", "home": str(tmp_path)},
    )
    dispatch._pre_resolve_pinned_codex_account(
        resume_args, project_root=tmp_path, dispatch_id="pinned-resume-order"
    )
    assert resume_args._codex_pre_resolved_account == "A"
    assert "account A ranks 2/2 by reset urgency; B needs it most" in capsys.readouterr().err


def test_pinned_codex_without_cached_usage_skips_warning_probe(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
):
    monkeypatch.setattr(dispatch, "_codex_seat_state_payload", lambda: None)
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: pytest.fail("pin warning must not probe usage"),
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_admission_reason",
        lambda *_args, **_kwargs: pytest.fail("pin warning must not wait on seatd"),
    )
    monkeypatch.setattr(
        dispatch,
        "resolve_codex_home",
        lambda *_args, **_kwargs: (str(tmp_path), "A"),
    )
    args = SimpleNamespace(agent="codex", account="A", model=None)

    dispatch._pre_resolve_pinned_codex_account(
        args, project_root=tmp_path, dispatch_id="pinned-no-cache"
    )

    assert args._codex_pre_resolved_account == "A"
    assert capsys.readouterr().err == ""


def test_codex_selection_preserves_weekly_resume_reserve(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(
        dispatch,
        "_configured_account_names",
        lambda engine: ["reserved", "available"],
    )
    monkeypatch.setattr(
        dispatch,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [
            _codex_probe_row("reserved", "95%", weekly_used_percent=95),
            _codex_probe_row("available", "80%", weekly_used_percent=40),
        ],
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda *args, **kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {f"codex/{kwargs['account']}": {"active_weight": 0, "cap": 30}},
        },
    )

    selected, rejected = dispatch.select_codex_account()

    assert selected == "available"
    assert rejected == [{"account": "reserved", "reason": "weekly resume reserve"}]


def test_unverified_resolver_account_is_not_promoted(monkeypatch, tmp_path):
    home = tmp_path / "unverified-home"
    monkeypatch.setattr(dispatch, "_configured_account_names", lambda engine: [])
    monkeypatch.setattr(dispatch, "_codex_seat_api", lambda: SimpleNamespace(
        resolve_codex_seat=lambda *_args: (str(home), "mystery")
    ))
    monkeypatch.setattr(usage, "collect_usage", lambda **kwargs: [])

    assert dispatch.resolve_codex_home(tmp_path, None, "unknown-health") == (
        None,
        "host",
    )


def test_resolver_only_account_without_numeric_headroom_is_not_promoted(
    monkeypatch, tmp_path
):
    home = tmp_path / "unmeasured-home"
    monkeypatch.setattr(dispatch, "_configured_account_names", lambda engine: [])
    monkeypatch.setattr(
        dispatch,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=lambda *_args: (str(home), "mystery")
        ),
    )
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_rows", lambda *_args, **_kwargs: []
    )
    monkeypatch.setattr(
        dispatch, "_codex_usage_probe_says_usable", lambda *_args, **_kwargs: True
    )
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(
        dispatch.goalflight_capacity,
        "launch_slot_budget",
        lambda *args, **kwargs: {
            "account_remaining": 30,
            "request_weight": 1.0,
            "by_account": {"codex/mystery": {"active_weight": 0, "cap": 30}},
        },
    )

    assert dispatch.resolve_codex_home(tmp_path, None, "unmeasured-health") == (
        None,
        "host",
    )


def test_status_and_usage_render_account_active_cap(isolated_capacity):
    cap.ACCOUNT_CAPS["codex"] = {"alpha": 2, "beta": 2}
    assert _acquire("alpha")[0] == 0
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        rc = cap.main(["status", "--json", "--ram-mb", "65536"])
    assert rc == 0
    status = json.loads(output.getvalue())
    assert status["by_account"]["codex/alpha"]["active"] == 1
    assert status["by_account"]["codex/alpha"]["cap"] == 2
    rendered = usage.render_table(
        [{"provider": "codex", "account": "alpha", "used": "10%", "remaining": "90%", "reset_at": None, "flags": [], "evidence": {}}],
        now=0,
        capacity_rows=status["by_account"],
    )
    assert "codex/alpha: active=1" in rendered
    assert "cap=2" in rendered


def test_status_and_usage_render_grok_account_active_cap(isolated_capacity):
    cap.ACCOUNT_CAPS["grok"] = {"default": 50}
    assert _acquire("alpha", agent="grok-code")[0] == 0
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        rc = cap.main(["status", "--json", "--ram-mb", "65536"])
    assert rc == 0
    status = json.loads(output.getvalue())
    row = status["by_account"]["grok/alpha"]
    assert row["active"] == 1
    assert row["cap"] == 50
    rendered = usage.render_table(
        [{
            "provider": "grok",
            "account": "alpha",
            "used": "10%",
            "remaining": "90%",
            "reset_at": None,
            "flags": [],
            "evidence": {},
        }],
        now=0,
        capacity_rows=status["by_account"],
    )
    assert "grok/alpha: active=1" in rendered
    assert "cap=50" in rendered


def test_status_and_usage_mark_zero_cap_account_out_of_rotation(isolated_capacity):
    cap.ACCOUNT_CAPS["grok"] = {"disabled": 0}
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        assert cap.main(["status", "--ram-mb", "65536"]) == 0
    assert "grok/disabled active=0 weight=0.0 cap=0 (out of rotation)" in output.getvalue()

    rendered = usage.render_table(
        [{
            "provider": "grok",
            "account": "disabled",
            "used": "?",
            "remaining": "?",
            "reset_at": None,
            "flags": [],
            "evidence": {},
        }],
        now=0,
        capacity_rows=cap.account_capacity_status(),
    )
    assert "grok/disabled: active=0 weight=0.0 cap=0 (out of rotation)" in rendered


def _set_project_allowlist(monkeypatch, value, *, load_error=None) -> None:
    monkeypatch.setattr(
        dispatch.goalflight_agent_limits,
        "LOCAL_OVERRIDES",
        {"account_project_allowlist": value},
    )
    monkeypatch.setattr(
        dispatch.goalflight_agent_limits,
        "LOCAL_OVERRIDES_LOAD_ERROR",
        load_error,
    )
    monkeypatch.setattr(
        dispatch.goalflight_agent_limits,
        "ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR",
        None,
        raising=False,
    )


def _grok_account_args(monkeypatch, tmp_path: Path, root: Path, *, account="seat"):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))
    account_home = home / ".goal-flight" / "accounts" / account / "grok"
    auth = account_home / ".grok" / "auth.json"
    auth.parent.mkdir(parents=True, exist_ok=True)
    auth.write_text("{}", encoding="utf-8")
    if root.is_dir():
        subprocess.run(["git", "init", "-q", str(root)], check=True)
    return SimpleNamespace(
        agent="grok-code",
        account=account,
        project_root=str(root),
        cwd=str(root),
    )


def test_restricted_account_admits_exact_allowlisted_project(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "public-project"
    root.mkdir()
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(root)]}})
    args = _grok_account_args(monkeypatch, tmp_path, root)

    assert dispatch._account_project_allowlist_reason("grok", "seat", root) is None
    assert dispatch._resolve_account_env(args)["HOME"].endswith("/accounts/seat/grok")


def test_restricted_account_refuses_non_allowlisted_project_on_fresh_admission(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "private-project"
    approved = tmp_path / "public-project"
    root.mkdir()
    approved.mkdir()
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(approved)]}})
    args = _grok_account_args(monkeypatch, tmp_path, root)

    with pytest.raises(dispatch.DispatchUsageError) as exc:
        dispatch._resolve_account_env(args)

    text = str(exc.value)
    assert "grok" in text and "seat" in text
    assert str(root.resolve()) in text
    assert "restricted to an allowlist" in text


def test_malformed_allowlist_refuses_all_grok_accounts(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "project"
    root.mkdir()
    _set_project_allowlist(
        monkeypatch,
        {"grok": {"restricted": "not-a-root-list"}},
    )
    args = _grok_account_args(monkeypatch, tmp_path, root, account="unrestricted")

    with pytest.raises(dispatch.DispatchUsageError, match="restricted to an allowlist"):
        dispatch._resolve_account_env(args)


def test_restricted_account_refuses_unresolvable_project_root(
    isolated_capacity, monkeypatch, tmp_path
):
    missing = tmp_path / "missing-project"
    approved = tmp_path / "public-project"
    approved.mkdir()
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(approved)]}})
    args = _grok_account_args(monkeypatch, tmp_path, missing)

    reason = dispatch._account_project_allowlist_reason("grok", "seat", missing)

    assert reason is not None
    assert "grok" in reason and "seat" in reason
    assert "unresolvable" in reason
    assert "restricted to an allowlist" in reason


def test_restricted_account_refuses_malformed_and_unreadable_allowlist(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "project"
    root.mkdir()
    args = _grok_account_args(monkeypatch, tmp_path, root)
    _set_project_allowlist(monkeypatch, {"grok": {"seat": "not-a-list"}})

    with pytest.raises(dispatch.DispatchUsageError, match="restricted to an allowlist"):
        dispatch._resolve_account_env(args)

    limits = dispatch.goalflight_agent_limits
    unreadable_path = tmp_path / "capacity-conf-directory"
    unreadable_path.mkdir()
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)
    loaded = limits.load_local_overrides(unreadable_path)
    load_error = limits.local_overrides_load_error()
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES", loaded)
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES_LOAD_ERROR", load_error)
    reason = dispatch._account_project_allowlist_reason("grok", "seat", root)
    assert reason is not None and "could not be read" in reason


def test_prefix_collision_does_not_admit_sibling_project(
    isolated_capacity, monkeypatch, tmp_path
):
    allowed = tmp_path / "pm"
    collision = tmp_path / "ex2"
    allowed.mkdir()
    collision.mkdir()
    subprocess.run(["git", "init", "-q", str(allowed)], check=True)
    subprocess.run(["git", "init", "-q", str(collision)], check=True)
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(allowed)]}})

    reason = dispatch._account_project_allowlist_reason(
        "grok", "seat", collision
    )

    assert reason is not None
    assert str(collision.resolve()) in reason


def test_independent_private_repo_under_claude_worktrees_is_not_collapsed(
    isolated_capacity, monkeypatch, tmp_path
):
    approved = tmp_path / "approved"
    private = approved / ".claude" / "worktrees" / "private"
    private.mkdir(parents=True)
    approved.mkdir(exist_ok=True)
    subprocess.run(["git", "init", "-q", str(private)], check=True)
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(approved)]}})

    assert dispatch.goalflight_task.resolve_project_root(str(private)) == private.resolve()
    reason = dispatch._account_project_allowlist_reason("grok", "seat", private)
    assert reason is not None
    assert str(private.resolve()) in reason


def test_git_verified_claude_managed_worktree_still_maps_to_parent(tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
    subprocess.run(
        ["git", "-C", str(root), "config", "user.email", "test@example.com"],
        check=True,
    )
    (root / "tracked.txt").write_text("project\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(root), "commit", "-qm", "initial"], check=True)
    managed = root / ".claude" / "worktrees" / "managed"
    managed.parent.mkdir(parents=True)
    subprocess.run(
        ["git", "-C", str(root), "worktree", "add", "-q", "-b", "managed", str(managed)],
        check=True,
    )

    assert dispatch.goalflight_task.resolve_project_root(str(managed)) == root.resolve()


def test_unknown_allowlist_engine_key_fails_closed(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "private-project"
    approved = tmp_path / "public-project"
    root.mkdir()
    approved.mkdir()
    _set_project_allowlist(monkeypatch, {"Grok": {"restricted": [str(approved)]}})
    args = _grok_account_args(monkeypatch, tmp_path, root, account="restricted")

    with pytest.raises(dispatch.DispatchUsageError, match="allowlist"):
        dispatch._resolve_account_env(args)


@pytest.mark.parametrize("account", ["gmail", "./gmail", "gmail/", "GMAIL"])
def test_account_alias_uses_the_configured_filesystem_cap(
    isolated_capacity, monkeypatch, tmp_path, account
):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))
    accounts = home / ".goal-flight" / "accounts"
    seat = accounts / "gmail" / "grok"
    (seat / ".grok").mkdir(parents=True)
    (seat / ".grok" / "auth.json").write_text("{}", encoding="utf-8")
    if account == "GMAIL" and not (accounts / "GMAIL").exists():
        (accounts / "GMAIL").symlink_to(accounts / "gmail", target_is_directory=True)
    cap.ACCOUNT_CAPS = {"grok": {"gmail": 0, "default": 50}}

    budget = cap.launch_slot_budget("grok", account=account)
    assert budget["account_remaining"] == 0


@pytest.mark.parametrize("account", ["gmail", "./gmail", "gmail/", "GMAIL"])
def test_account_alias_cannot_bypass_project_allowlist(
    isolated_capacity, monkeypatch, tmp_path, account
):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))
    accounts = home / ".goal-flight" / "accounts"
    seat = accounts / "gmail" / "grok"
    (seat / ".grok").mkdir(parents=True)
    (seat / ".grok" / "auth.json").write_text("{}", encoding="utf-8")
    if account == "GMAIL" and not (accounts / "GMAIL").exists():
        (accounts / "GMAIL").symlink_to(accounts / "gmail", target_is_directory=True)
    root = tmp_path / "private-project"
    approved = tmp_path / "public-project"
    root.mkdir()
    approved.mkdir()
    _set_project_allowlist(monkeypatch, {"grok": {"gmail": [str(approved)]}})
    args = SimpleNamespace(
        agent="grok-code",
        account=account,
        project_root=str(root),
        cwd=str(root),
    )

    with pytest.raises(dispatch.DispatchUsageError, match="restricted to an allowlist"):
        dispatch._resolve_account_env(args)


@pytest.mark.parametrize("alias_kind", ["symlink", "unicode"])
def test_symlink_and_unicode_account_spellings_share_grok_policy_identity(
    isolated_capacity, monkeypatch, tmp_path, alias_kind
):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))
    accounts = home / ".goal-flight" / "accounts"
    configured_name = "restricted"
    if alias_kind == "unicode":
        configured_name = unicodedata.normalize("NFD", "réstricted")
        alias = unicodedata.normalize("NFC", configured_name)
    else:
        alias = "alias"
    configured = accounts / configured_name
    seat = configured / "grok"
    (seat / ".grok").mkdir(parents=True)
    (seat / ".grok" / "auth.json").write_text("{}", encoding="utf-8")
    alias_path = accounts / alias
    if not alias_path.exists():
        alias_path.symlink_to(configured, target_is_directory=True)
    root = tmp_path / "private-project"
    root.mkdir()
    approved = tmp_path / "public-project"
    approved.mkdir()
    cap.ACCOUNT_CAPS = {"grok": {configured_name: 0, "default": 50}}
    _set_project_allowlist(
        monkeypatch,
        {"grok": {configured_name: [str(approved)]}},
    )

    budget = cap.launch_slot_budget("grok", account=alias)
    assert budget["account_remaining"] == 0
    cap.ACCOUNT_CAPS = {"grok": {configured_name: 10, "default": 50}}
    args = SimpleNamespace(
        agent="grok-code",
        account=alias,
        project_root=str(root),
        cwd=str(root),
    )
    with pytest.raises(dispatch.DispatchUsageError, match="restricted to an allowlist"):
        dispatch._resolve_account_env(args)


def test_seat_and_read_only_worktrees_match_their_parent_allowlist(
    isolated_capacity, monkeypatch, tmp_path
):
    root = tmp_path / "project"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
    subprocess.run(
        ["git", "-C", str(root), "config", "user.email", "test@example.com"],
        check=True,
    )
    (root / "tracked.txt").write_text("project\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "tracked.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(root), "commit", "-qm", "initial"], check=True
    )
    seat = root / "worktrees" / "s-1"
    read_only = root / "worktrees" / ".goalflight-readonly" / "checkout-1"
    seat.parent.mkdir()
    read_only.parent.mkdir(parents=True)
    subprocess.run(
        ["git", "-C", str(root), "worktree", "add", "-q", "-b", "seat-1", str(seat)],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(root), "worktree", "add", "-q", "--detach", str(read_only)],
        check=True,
    )
    _grok_account_args(monkeypatch, tmp_path, root)
    _set_project_allowlist(monkeypatch, {"grok": {"seat": [str(root)]}})

    assert dispatch._account_project_allowlist_reason("grok", "seat", seat) is None
    assert dispatch._account_project_allowlist_reason("grok", "seat", read_only) is None


def test_grok_account_suggestion_skips_project_restricted_seat(
    isolated_capacity, monkeypatch, tmp_path
):
    import grok_seats

    root = tmp_path / "private-project"
    approved = tmp_path / "public-project"
    root.mkdir()
    approved.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(["git", "init", "-q", str(approved)], check=True)
    home = tmp_path / "home"
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))
    for account in ("restricted", "open"):
        credential_dir = (
            home / ".goal-flight" / "accounts" / account / "grok" / ".grok"
        )
        credential_dir.mkdir(parents=True)
    _set_project_allowlist(monkeypatch, {"grok": {"restricted": [str(approved)]}})
    monkeypatch.setattr(dispatch, "_account_quota_blocked", lambda *args, **kwargs: False)
    monkeypatch.setattr(dispatch, "_grok_account_admission_reason", lambda *args, **kwargs: None)

    def choose(*, exclude=None, **_kwargs):
        for candidate in ("restricted", "open"):
            if candidate not in (exclude or set()):
                return candidate
        raise grok_seats.NoUsableSeat("no usable account")

    monkeypatch.setattr(grok_seats, "select_seat", choose)
    monkeypatch.setattr(grok_seats, "load_states", lambda: None)

    assert dispatch._select_healthy_grok_account(project_root=root) == "open"
