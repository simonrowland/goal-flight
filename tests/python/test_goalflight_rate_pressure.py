"""Tests for scripts/goalflight_rate_pressure.py — adaptive rate-limit walkback.

Test surface covers:
- provider_for() agent → provider mapping, including aliasing (cursor +
  cursor-agent collapse to "cursor"; codex + codex-acp collapse to "openai").
- detect_rate_limit_signature() across vendor error shapes and goal-flight's
  own state classifications (blocked_session_limit / blocked_auth / failed
  with rate-limit text in status).
- pressure_per_provider() windowing — records older than the window are
  excluded; multiple labels for the same provider sum correctly.
- recommend() — provider-level cap halving (floor 1), fallback-provider list
  populated, only providers at-or-above threshold appear; model-capacity
  pressure stays label-scoped.
- collect_records() reads a tmp state dir cleanly.
"""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("rate-pressure fixtures assert POSIX /tmp state paths")

import json
import os
import sys
import tempfile
import time
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_rate_pressure as rp  # noqa: E402


def assert_eq(name, got, expected):
    if got != expected:
        raise AssertionError(f"{name}: got {got!r}, expected {expected!r}")


def assert_true(name, cond):
    if not cond:
        raise AssertionError(name)


# ----- provider_for() -----

def test_provider_for_known_aliases():
    """cursor/cursor-agent → cursor; codex/codex-acp → openai; etc."""
    assert_eq("cursor → cursor", rp.provider_for("cursor"), "cursor")
    assert_eq("cursor-agent → cursor", rp.provider_for("cursor-agent"), "cursor")
    assert_eq("codex → openai", rp.provider_for("codex"), "openai")
    assert_eq("codex-acp → openai", rp.provider_for("codex-acp"), "openai")
    assert_eq("grok → xai", rp.provider_for("grok"), "xai")
    assert_eq("claude → anthropic-session", rp.provider_for("claude"), "anthropic-session")
    assert_eq("claude-code-cli-acp → anthropic-cli-acp",
              rp.provider_for("claude-code-cli-acp"), "anthropic-cli-acp")
    # The moonshot handle and legacy records carrying the retired "kimi" label
    # draw from the same Moonshot budget.
    assert_eq("moonshot → moonshot", rp.provider_for("moonshot"), "moonshot")
    assert_eq("kimi (legacy) → moonshot", rp.provider_for("kimi"), "moonshot")


def test_provider_for_unknown():
    """Unknown labels return None (caller skips them)."""
    assert_eq("unknown label", rp.provider_for("future-worker-9000"), None)


def test_provider_for_bash_tail_variants():
    """bash-tail labels emitted by watch-dispatch-tail.sh map to the same
    provider as their ACP/Agent equivalents — same vendor budget, different
    dispatch shape. claude-bash-tail specifically maps to anthropic-api
    (claude -p is API-billed, separate from session)."""
    assert_eq("claude-bash-tail → anthropic-api",
              rp.provider_for("claude-bash-tail"), "anthropic-api")
    assert_eq("codex-bash-tail → openai",
              rp.provider_for("codex-bash-tail"), "openai")
    assert_eq("grok-bash-tail → xai",
              rp.provider_for("grok-bash-tail"), "xai")
    assert_eq("opencode → openai",
              rp.provider_for("opencode"), "openai")
    assert_eq("opencode-acp → openai",
              rp.provider_for("opencode-acp"), "openai")
    assert_eq("opencode-bash-tail → openai",
              rp.provider_for("opencode-bash-tail"), "openai")


# ----- detect_rate_limit_signature() -----

def test_detect_blocked_session_limit_state():
    """goal-flight's own classification triggers detection even without status payload."""
    record = {"agent": "claude", "state": "blocked_session_limit"}
    assert_true("blocked_session_limit detected from state alone",
                rp.detect_rate_limit_signature(record, None))


def test_detect_blocked_auth_state_does_not_trigger():
    """blocked_auth is intentionally NOT counted as rate pressure.

    Codex r3 review (2026-05-19) flagged that auth/config failures need
    credential repair, not cap-halving. The walkback's recommendation
    would mask the real fix. Keep blocked_auth out of the rate-limit bucket.
    """
    record = {"agent": "codex", "state": "blocked_auth"}
    assert_eq("blocked_auth NOT detected as rate pressure",
              rp.detect_rate_limit_signature(record, None), False)


def test_detect_failed_with_rate_limit_error():
    """Failed state plus rate-limit substring in status.error triggers."""
    record = {"agent": "claude", "state": "failed"}
    status = {"error": {"code": 429, "message": "rate_limit_exceeded"}}
    assert_true("failed + rate_limit_exceeded", rp.detect_rate_limit_signature(record, status))


def test_detect_failed_with_anthropic_signature():
    """anthropic.RateLimitError pattern."""
    record = {"agent": "claude", "state": "failed"}
    status = {"error": "anthropic.RateLimitError: too many requests"}
    assert_true("anthropic.RateLimitError detected", rp.detect_rate_limit_signature(record, status))


def test_detect_failed_with_usage_limit_text_excerpt():
    """The status.text_excerpt path is also scanned."""
    record = {"agent": "claude", "state": "failed"}
    status = {"text_excerpt": "You've hit your limit — resets at 2am."}
    assert_true("usage-limit text in excerpt", rp.detect_rate_limit_signature(record, status))


def test_detect_failed_with_codex_model_capacity_message():
    """Codex's selected-model capacity failure is label-scoped pressure."""
    record = {"agent": "codex", "state": "failed"}
    status = {"error": "ERROR: Selected model is at capacity. Please try a different model."}
    assert_true("codex model capacity detected", rp.detect_rate_limit_signature(record, status))
    assert_eq("codex model capacity scope",
              rp.detect_pressure_scope(record, status), rp.MODEL_CAPACITY_SCOPE)


def test_detect_failed_unrelated_error_does_not_trigger():
    """Failed state with non-rate-limit error doesn't trigger."""
    record = {"agent": "codex", "state": "failed"}
    status = {"error": "TypeError: object has no attribute 'foo'"}
    assert_eq("unrelated TypeError", rp.detect_rate_limit_signature(record, status), False)


def test_detect_complete_state_does_not_trigger():
    """Successful dispatches never trigger, regardless of status content."""
    record = {"agent": "claude", "state": "complete"}
    status = {"text_excerpt": "tested rate_limit handler — passed"}
    assert_eq("complete state ignored", rp.detect_rate_limit_signature(record, status), False)


def test_detect_inconclusive_timeout_with_rate_limit_status():
    """inconclusive_timeout + rate-limit excerpt does trigger (worker stalled mid-limit)."""
    record = {"agent": "claude", "state": "inconclusive_timeout"}
    status = {"text_excerpt": "Got 429 from API, retrying..."}
    assert_true("inconclusive_timeout + 429", rp.detect_rate_limit_signature(record, status))


def test_detect_worker_dead_with_rate_limit_record_error():
    """worker_dead + ledger error text triggers after dispatch tail enrichment."""
    record = {"agent": "codex", "state": "worker_dead", "error": {"tail_excerpt": "usage limit; try again later"}}
    assert_eq(
        "worker_dead rate-limit scope",
        rp.detect_pressure_scope(record, None),
        rp.ACCOUNT_RATE_LIMIT_SCOPE,
    )


def test_detect_rate_limited_complete_exit_record_error():
    """A complete/exit-0 dispatch reclassified as rate_limited remains visible."""
    record = {
        "agent": "codex",
        "state": "rate_limited",
        "error": {
            "message": "dispatch_worker_rate_limited",
            "reason": "marker:COMPLETE",
            "tail_excerpt": "You've hit your usage limit. Please try again at 6:13 AM.",
        },
    }
    assert_eq(
        "rate_limited complete-exit signal",
        rp.detect_pressure_scope(record, None),
        rp.ACCOUNT_RATE_LIMIT_SCOPE,
    )


def test_detect_worker_dead_with_rate_limit_status_reason():
    record = {"agent": "codex", "state": "worker_dead"}
    status = {
        "reason": {
            "message": "dispatch_worker_rate_limited",
            "tail_excerpt": "You've hit your usage limit. Please try again later.",
        }
    }
    assert_eq(
        "worker_dead status reason scope",
        rp.detect_pressure_scope(record, status),
        rp.ACCOUNT_RATE_LIMIT_SCOPE,
    )


def test_detect_running_ledger_with_terminal_rate_limited_status_fallback():
    """Ledger stuck running but status plane terminal must count once."""
    state_dir = Path("/tmp") / f"goal-flight-test-fallback-{int(time.time())}"
    runs = state_dir / "runs.d"
    runs.mkdir(parents=True, exist_ok=True)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    status_path = state_dir / "status-fallback-rate.status.json"
    status = {
        "state": "rate_limited",
        "reason": {
            "message": "dispatch_worker_rate_limited",
            "tail_excerpt": "You've hit your usage limit. Please try again later.",
        },
    }
    status_path.write_text(json.dumps(status), encoding="utf-8")
    record = {
        "agent": "codex",
        "state": "running",
        "dispatch_id": "status-fallback-rate",
        "updated_at": now_iso,
        "status_path": str(status_path),
    }
    try:
        assert_eq(
            "running ledger + rate_limited status",
            rp.detect_pressure_scope(record, status),
            rp.ACCOUNT_RATE_LIMIT_SCOPE,
        )
        (runs / "status-fallback-rate.json").write_text(json.dumps(record), encoding="utf-8")
        (runs / "clean.json").write_text(
            json.dumps(
                {
                    "agent": "codex",
                    "state": "complete",
                    "updated_at": now_iso,
                    "dispatch_id": "clean",
                }
            ),
            encoding="utf-8",
        )
        records = rp.collect_records(state_dir)
        pressure = rp.pressure_per_provider(records, window_seconds=600, now_ts=time.time())
        assert_eq("fallback counts exactly once", pressure.get("provider:openai"), 1)
    finally:
        for path in runs.glob("*.json"):
            path.unlink()
        status_path.unlink(missing_ok=True)
        runs.rmdir()
        state_dir.rmdir()


def test_detect_running_ledger_with_complete_status_not_counted():
    record = {"agent": "codex", "state": "running", "dispatch_id": "status-fallback-clean"}
    status = {"state": "complete", "reason": "marker:COMPLETE"}
    assert_eq(
        "running ledger + complete status excluded",
        rp.detect_pressure_scope(record, status),
        None,
    )


def test_detect_terminal_ledger_not_double_counted_with_status_fallback():
    """Terminal ledger state wins; status fallback must not add a second hit."""
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    record = {
        "agent": "codex",
        "state": "rate_limited",
        "dispatch_id": "ledger-terminal-once",
        "updated_at": now_iso,
        "error": {"message": "dispatch_worker_rate_limited", "tail_excerpt": "usage limit"},
    }
    status = {
        "state": "rate_limited",
        "reason": {"message": "dispatch_worker_rate_limited", "tail_excerpt": "usage limit"},
    }
    assert_eq(
        "terminal ledger scope",
        rp.detect_pressure_scope(record, status),
        rp.ACCOUNT_RATE_LIMIT_SCOPE,
    )
    pressure = rp.pressure_per_provider([record], window_seconds=600, now_ts=time.time())
    assert_eq("terminal ledger counts once", pressure.get("provider:openai"), 1)


def test_detect_try_again_at_pattern():
    record = {"agent": "codex", "state": "failed"}
    status = {"error": "You've hit your usage limit. Please try again at 6:13 AM."}
    assert_true("try again at pattern", rp.detect_rate_limit_signature(record, status))


def test_limit_signature_carries_measured_kind_and_timing_evidence():
    """Exhausted specimen is verbatim from the 2026-08-05
    synthetic seat-probe/controller-registry tails under the test temporary directory.
    The transient specimen uses the standard HTTP 429 + Retry-After carrier;
    the generic rate-limit line deliberately supplies no distinguishing fact.
    """
    exhausted = rp.rate_limit_signature_in_text(
        "ERROR: You've hit your usage limit. Visit "
        "https://chatgpt.com/codex/settings/usage to purchase more credits or "
        "try again at Aug 8th, 2026 1:17 PM."
    )
    transient = rp.rate_limit_signature_in_text(
        "ERROR HTTP 429 Too Many Requests; Retry-After: 45"
    )
    unknown = rp.rate_limit_signature_in_text("ERROR provider rate limit reached")

    assert_eq("weekly wall kind", exhausted.get("limit_kind"), "exhausted")
    assert_eq("weekly wall state", exhausted.get("state"), "quota_exhausted")
    assert_true("weekly wall reset carried", str(exhausted.get("reset_at")).startswith("2026-08-08T13:17:00"))
    assert_eq("weekly wall retry absent", exhausted.get("retry_after"), None)
    assert_eq("429 kind", transient.get("limit_kind"), "transient")
    assert_eq("429 state", transient.get("state"), "transient_throttle")
    assert_eq("429 retry-after", transient.get("retry_after"), 45.0)
    assert_eq("429 reset absent", transient.get("reset_at"), None)
    assert_eq("ambiguous kind", unknown.get("limit_kind"), "unknown")
    assert_eq("ambiguous state", unknown.get("state"), "limit_unknown")
    assert_eq("ambiguous reset absent", unknown.get("reset_at"), None)
    assert_eq("ambiguous retry absent", unknown.get("retry_after"), None)


def test_unknown_signature_with_retry_after_upgrades_to_transient():
    """A generic rate-limit line cannot distinguish kind on its own; a measured
    Retry-After is the distinguishing fact, so the pair reads as transient."""
    evidence = rp.rate_limit_signature_in_text("ERROR provider rate limit; Retry-After: 30")

    assert_eq("unknown+retry-after kind", evidence.get("limit_kind"), "transient")
    assert_eq("unknown+retry-after state", evidence.get("state"), "transient_throttle")
    assert_eq("unknown+retry-after seconds", evidence.get("retry_after"), 30.0)


# ----- moonshot/kimi signatures (2026-07-20 kimi-worker dogfood) -----

def test_detect_moonshot_kimi_signatures():
    """Each new moonshot/kimi signature classifies a failed kimi worker as
    account rate-limit pressure. Sources per signature noted inline."""
    S = rp.detect_pressure_scope
    A = rp.ACCOUNT_RATE_LIMIT_SCOPE
    kimi_failed = {"agent": "kimi", "state": "failed"}
    # kimi-code CLI error class dump (VERIFIED: v0.27.0 binary,
    # APIProviderRateLimitError extends APIStatusError)
    assert_eq(
        "kimi CLI error class name",
        S(kimi_failed, {"error": "APIProviderRateLimitError: request failed"}),
        A,
    )
    # moonshot 429 engine-overload prose alone (VERIFIED: official error
    # reference) — no envelope here, so the prose pattern itself must match
    assert_eq(
        "moonshot engine-overload prose",
        S(kimi_failed, {"error": "The engine is currently overloaded, please try again later"}),
        A,
    )
    # moonshot RPM-cap prose (source: kimi-code's own matcher regex
    # /reached .*max rpm/ in the v0.27.0 binary; exact server text UNVERIFIED)
    assert_eq(
        "moonshot max-rpm prose",
        S(kimi_failed, {"error": "reached account max rpm 60"}),
        A,
    )
    # moonshot error envelope status anchor with prose NO other pattern
    # catches — proves the "status code: 429" anchor independently
    assert_eq(
        "moonshot envelope status anchor",
        S(kimi_failed, {"error": "error, status code: 429, message: slow down please"}),
        A,
    )
    # Full documented envelope form end-to-end (official error reference).
    assert_eq(
        "moonshot envelope + engine prose",
        S(kimi_failed, {"error": "error, status code: 429, message: The engine is currently overloaded, please try again later"}),
        A,
    )
    # These three carrier-specific cases replace quota/code strings already
    # covered by the pre-existing "usage limit" / "rate_limit" substrings.
    # Each depends on a new Moonshot signature and returns None on main.
    assert_eq(
        "moonshot CLI class in ledger error",
        S({"agent": "kimi", "state": "failed", "error": "APIProviderRateLimitError: request failed"}, None),
        A,
    )
    assert_eq(
        "moonshot engine overload in result text",
        S(kimi_failed, {"result_text": "The engine is currently overloaded, please try again later"}),
        A,
    )
    assert_eq(
        "moonshot envelope in text excerpt",
        S(kimi_failed, {"text_excerpt": "error, status code: 429, message: slow down please"}),
        A,
    )


def test_detect_moonshot_non_rate_limit_text_excluded():
    """Precision guard: ordinary prose containing 'limit', moonshot's 400
    request-format 'exceeds limit' error, and bare 429 in ids must NOT
    classify as rate-limit pressure."""
    S = rp.detect_pressure_scope
    kimi_failed = {"agent": "kimi", "state": "failed"}
    assert_eq(
        "ordinary prose with 'limit'",
        S(kimi_failed, {"error": "the limit of this buffer is 4096 bytes"}),
        None,
    )
    assert_eq(
        "moonshot 400 size-format error excluded",
        S(kimi_failed, {"error": "error, status code: 400, message: total message size 5943865 exceeds limit 2097152"}),
        None,
    )
    assert_eq(
        "moonshot 400 token-limit error excluded",
        S(kimi_failed, {"error": "Invalid request: Your request exceeded model token limit: 262144 (requested: 558009)"}),
        None,
    )
    assert_eq(
        "bare 429 in a request id excluded",
        S(kimi_failed, {"error": "request id=4298817 failed with TypeError"}),
        None,
    )
    assert_eq(
        "ordinary motor max-rpm prose excluded globally",
        S(
            {"agent": "codex", "state": "failed"},
            {"error": "configure max rpm for the spindle motor to 24000"},
        ),
        None,
    )
    assert_eq(
        "bare max-rpm signature excluded",
        rp.rate_limit_signature_in_text("// max rpm setting"),
        None,
    )
    assert_eq(
        "anchored max-rpm signature retained",
        rp.rate_limit_signature_in_text("reached account max rpm 60"),
        "reached ... max rpm",
    )
    # and the same prose on a SUCCESSFUL dispatch is still ignored outright
    assert_eq(
        "complete state ignores quota echo",
        S({"agent": "kimi", "state": "complete"}, {"result_text": "docs discuss the engine is currently overloaded banner"}),
        None,
    )


def test_pressure_kimi_worker_maps_to_moonshot():
    """A kimi worker failing with moonshot rate-limit prose counts once under
    provider:moonshot (AGENT_TO_PROVIDER wiring, end to end)."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        {
            "dispatch_id": "k1",
            "agent": "kimi",
            "state": "failed",
            "updated_at": recent_iso,
            "status_path": None,
            "error": "error, status code: 429, message: The engine is currently overloaded, please try again later",
        },
        {
            "dispatch_id": "k2",
            "agent": "kimi",
            "state": "failed",
            "updated_at": recent_iso,
            "status_path": None,
            "error": "column limit reached in local CSV parser",  # NOT a rate signal
        },
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("kimi rate-limit record → moonshot", counts.get("provider:moonshot"), 1)


# ----- pressure_per_provider() -----

def _build_record(agent, state, updated_at, dispatch_id="d"):
    return {
        "dispatch_id": dispatch_id,
        "agent": agent,
        "state": state,
        "updated_at": updated_at,
        "status_path": None,
    }


def _three_openai_seat_billing():
    shared_labels = ["codex", "codex-acp", "codex-bash-tail"]
    return {
        "schema": "goalflight.fleet.billing-accounts.v1",
        "schema_version": 1,
        "min_reader_version": 1,
        "accounts": [
            {
                "account_key": "000001",
                "limit_pool_id": "openai-simon",
                "agent_labels": shared_labels,
            },
            {
                "account_key": "000002",
                "limit_pool_id": "openai-tim",
                "agent_labels": shared_labels,
            },
            {
                "account_key": "000003",
                "limit_pool_id": "openai-default",
                "agent_labels": shared_labels,
            },
        ],
    }


def _real_billing_account_fixture():
    """Non-secret routing fields from the measured billing-accounts.json."""
    return {
        "accounts": [
            {
                "account_key": "openai/simon",
                "limit_pool_id": "openai-simon",
                "agent_labels": ["codex", "codex-acp", "codex-bash-tail"],
            },
            {
                "account_key": "openai/tim",
                "limit_pool_id": "openai-tim",
                "agent_labels": ["codex", "codex-acp", "codex-bash-tail"],
            },
            {
                "account_key": "anthropic/simon",
                "limit_pool_id": "anthropic-simon",
                "agent_labels": ["claude", "claude-code-cli-acp"],
            },
            {
                "account_key": "anthropic/tim",
                "limit_pool_id": "anthropic-tim",
                "agent_labels": ["claude", "claude-code-cli-acp"],
            },
            {
                "account_key": "cursor/shared",
                "limit_pool_id": "cursor-house",
                "agent_labels": ["cursor-agent", "cursor-acp"],
            },
            {
                "account_key": "grok/shared",
                "limit_pool_id": "grok-house",
                "agent_labels": ["grok", "grok-agent-stdio"],
            },
            {
                "account_key": "openai/default",
                "limit_pool_id": "openai-default",
                "agent_labels": ["codex", "codex-acp", "codex-bash-tail"],
            },
        ],
    }


def test_real_ledger_distribution_treats_default_as_placeholder():
    """The measured default records fall back by label, never one cross-provider seat."""
    distribution = {
        "claude": {"default": 2},
        "codex": {"000001": 85, "default": 11, "000002": 19, "000003": 10, "000004": 5},
        "codex-acp": {None: 8},
        "cursor": {"default": 3},
        "grok-code": {"default": 61},
        "grok-research": {"default": 6},
        "kimi": {"default": 9},
    }
    pool_map = rp.agent_limit_pool_map(_real_billing_account_fixture())
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = []
    for agent, accounts in distribution.items():
        for account, count in accounts.items():
            for idx in range(count):
                record = _build_record(agent, "blocked_session_limit", recent_iso, f"{agent}-{account}-{idx}")
                if account is not None:
                    record["account"] = account
                records.append(record)

    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now, pool_map=pool_map)
    assert_eq("default never becomes a seat", counts.get("account:openai:default"), None)
    assert_eq("xAI placeholders stay in xAI", counts.get("provider:xai"), 67)
    assert_eq("Cursor placeholders stay in Cursor", counts.get("provider:cursor"), 3)
    assert_eq("Moonshot placeholders stay in Moonshot", counts.get("provider:moonshot"), 9)
    # Multi-pool-declared labels (pool_map[label]=None) with placeholder accounts
    # use provider-ambiguous:<provider>, not provider:<provider>. Input path:
    # codex account=default → ACCOUNT_PLACEHOLDERS cleared → budget_key_for_agent
    # → provider-ambiguous:openai (19 = 11 codex default + 8 codex-acp None).
    assert_eq(
        "ambiguous OpenAI placeholders use ambiguous-provider key",
        counts.get("provider-ambiguous:openai"),
        19,
    )
    assert_eq(
        "ambiguous OpenAI placeholders do not use full provider roster key",
        counts.get("provider:openai"),
        None,
    )
    assert_eq(
        "ambiguous Anthropic placeholders use ambiguous-provider key",
        counts.get("provider-ambiguous:anthropic-session"),
        2,
    )
    assert_eq("sample OpenAI seat one", counts.get("account:openai:000001"), 85)
    assert_eq("sample OpenAI seat two", counts.get("account:openai:000002"), 19)
    assert_eq(
        "configured ambiguous labels retain provider-separated ambiguous keys",
        {agent: rp._budget_key_for_record({"account": "default"}, agent, pool_map=pool_map)
         for agent in ("claude", "codex")},
        {
            "claude": "provider-ambiguous:anthropic-session",
            "codex": "provider-ambiguous:openai",
        },
    )

    # The real ledger alias is not a declared billing key, but the qualified
    # provider still gives an honest label set. Account scope emits no
    # recommended_caps (no actuator).
    out = rp.recommend(counts, {label: 10 for label in rp.AGENT_TO_PROVIDER}, pool_map=pool_map)
    entries = {entry["budget_key"]: entry for entry in out["providers_under_pressure"]}
    ledger_entry = entries["account:openai:000002"]
    assert_eq(
        "real ledger alias resolves every OpenAI dispatch label",
        ledger_entry["labels"],
        [
            "codex",
            "codex-acp",
            "codex-bash-tail",
            "opencode",
            "opencode-acp",
            "opencode-bash-tail",
        ],
    )
    assert_eq("account scope emits empty recommended_caps", ledger_entry["recommended_caps"], {})
    assert_eq("real ledger alias provider", ledger_entry["provider"], "openai")
    assert_eq("real ledger alias resolution status", ledger_entry["label_resolution"]["status"], "resolved_with_warning")
    assert_eq(
        "real ledger mismatch is legible",
        ledger_entry["label_resolution"]["reason"],
        "ledger_account_not_declared_in_billing",
    )
    assert_true(
        "real billing vocabulary is named",
        "openai/tim" in ledger_entry["label_resolution"]["declared_account_keys"],
    )

    # Ambiguous provider pressure must only attach billing-declared labels.
    ambiguous_entry = entries["provider-ambiguous:openai"]
    assert_eq(
        "ambiguous codex pressure labels stay in billing-declared set",
        ambiguous_entry["labels"],
        ["codex", "codex-acp", "codex-bash-tail"],
    )
    assert_true(
        "opencode absent from ambiguous caps",
        "opencode" not in ambiguous_entry["recommended_caps"],
    )

    canonical = rp.recommend(
        {"account:openai:tim": 3},
        {label: 10 for label in rp.AGENT_TO_PROVIDER},
        pool_map=pool_map,
    )["providers_under_pressure"][0]
    assert_eq("canonical account resolves same labels", canonical["labels"], ledger_entry["labels"])
    assert_eq("canonical account resolves pool", canonical["limit_pool_id"], "openai-tim")
    assert_eq("canonical billing match", canonical["label_resolution"]["status"], "resolved")
    assert_eq("canonical account emits empty recommended_caps", canonical["recommended_caps"], {})


def test_pressure_isolated_by_dispatch_seat_with_shared_labels():
    """A dead seat must not add pressure to a live seat sharing its labels."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    pool_map = rp.agent_limit_pool_map(_three_openai_seat_billing())
    records = []
    for idx in range(3):
        record = _build_record("codex", "blocked_session_limit", recent_iso, f"dead-{idx}")
        record.update({"effective_account": "000002", "account": "000002"})
        records.append(record)
    for idx in range(41):
        record = _build_record("codex", "complete", recent_iso, f"live-{idx}")
        record.update({"effective_account": "000001", "account": "000001"})
        records.append(record)

    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now, pool_map=pool_map)
    assert_eq("only the exhausted seat is pressured", counts, {"account:openai:000002": 3})


def test_pressure_account_preference_fallback_and_model_scope():
    """effective_account wins, account is next, then label; model scope stays label-only."""
    billing = _three_openai_seat_billing()
    billing["accounts"].append({
        "account_key": "grok/shared",
        "limit_pool_id": "grok-house",
        "agent_labels": ["grok"],
    })
    pool_map = rp.agent_limit_pool_map(billing)
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))

    effective = _build_record("codex", "blocked_session_limit", recent_iso, "effective")
    effective.update({"effective_account": "000001", "account": "000002"})
    account = _build_record("codex", "blocked_session_limit", recent_iso, "account")
    account["account"] = "000002"
    label = _build_record("grok", "blocked_session_limit", recent_iso, "label")
    model = _build_record("codex", "failed", recent_iso, "model")
    model.update({
        "effective_account": "000002",
        "error": "ERROR: Selected model is at capacity. Please try a different model.",
    })

    counts = rp.pressure_per_provider(
        [effective, account, label, model],
        window_seconds=600,
        now_ts=now,
        pool_map=pool_map,
    )
    assert_eq(
        "seat fallback order plus label/model exceptions",
        counts,
        {
            "account:openai:000001": 1,
            "account:openai:000002": 1,
            "pool:grok-house": 1,
            "agent:codex": 1,
        },
    )


def test_unknown_account_is_own_key_but_missing_billing_keeps_legacy_key():
    """Unknown seats stay isolated; unavailable billing facts preserve legacy behavior."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    record = _build_record("codex", "blocked_session_limit", recent_iso, "unknown")
    record["account"] = "000004"

    configured = rp.pressure_per_provider(
        [record],
        window_seconds=600,
        now_ts=now,
        pool_map=rp.agent_limit_pool_map(_three_openai_seat_billing()),
    )
    missing = rp.pressure_per_provider(
        [record],
        window_seconds=600,
        now_ts=now,
        pool_map=rp.agent_limit_pool_map(None),
    )
    empty = rp.pressure_per_provider(
        [record],
        window_seconds=600,
        now_ts=now,
        pool_map=rp.agent_limit_pool_map({"accounts": []}),
    )
    plain_configured_map = rp.pressure_per_provider(
        [record],
        window_seconds=600,
        now_ts=now,
        pool_map={"codex": "openai-default"},
    )
    assert_eq("unknown configured seat gets its own key", configured, {"account:openai:000004": 1})
    assert_eq("missing billing keeps provider key", missing, {"provider:openai": 1})
    assert_eq("empty billing keeps provider key", empty, {"provider:openai": 1})
    assert_eq("plain configured map still isolates unknown seat", plain_configured_map, {"account:openai:000004": 1})


def test_pressure_recommend_round_trip_caps_pool_and_declared_seat():
    """Threshold pressure resolves real shared-label billing accounts."""
    billing = _real_billing_account_fixture()
    pool_map = rp.agent_limit_pool_map(billing)
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))

    seat_records = []
    pool_records = []
    unknown_records = []
    for idx in range(3):
        seat = _build_record("codex", "blocked_session_limit", recent_iso, f"seat-{idx}")
        seat["account"] = "openai/tim"
        seat_records.append(seat)
        pool = _build_record("grok", "blocked_session_limit", recent_iso, f"pool-{idx}")
        pool["account"] = "default"
        pool_records.append(pool)
        unknown = _build_record("codex", "blocked_session_limit", recent_iso, f"unknown-{idx}")
        unknown["account"] = "ledger-only-seat"
        unknown_records.append(unknown)

    pressure = rp.pressure_per_provider(
        seat_records + pool_records + unknown_records,
        window_seconds=600,
        now_ts=now,
        pool_map=pool_map,
    )
    assert_eq(
        "round-trip pressure keys",
        pressure,
        {"account:openai:tim": 3, "pool:grok-house": 3, "account:openai:ledger-only-seat": 3},
    )
    caps = {"codex": 10, "grok": 8, "cursor": 6}
    out = rp.recommend(pressure, caps, threshold=3, pool_map=pool_map)
    entries = {entry["budget_key"]: entry for entry in out["providers_under_pressure"]}
    seat_entry = entries["account:openai:tim"]
    pool_entry = entries["pool:grok-house"]
    unknown_entry = entries["account:openai:ledger-only-seat"]
    assert_eq(
        "declared seat labels resolve despite shared billing labels",
        seat_entry["labels"],
        ["codex", "codex-acp", "codex-bash-tail", "opencode", "opencode-acp", "opencode-bash-tail"],
    )
    # Account scope has no capacity actuator — recommended_caps must be empty.
    assert_eq(
        "declared seat emits empty recommended_caps (no actuator)",
        seat_entry["recommended_caps"],
        {},
    )
    assert_eq("pool labels resolve", pool_entry["labels"], ["grok", "grok-agent-stdio"])
    assert_eq("pool cap changes", pool_entry["recommended_caps"], {"grok": 4, "grok-agent-stdio": 2})
    assert_eq("unrelated lane absent from recommendations", any("cursor" in e["recommended_caps"] for e in entries.values()), False)
    assert_eq("ledger-only seat derives provider labels", unknown_entry["labels"], seat_entry["labels"])
    assert_eq(
        "ledger-only seat empty recommended_caps",
        unknown_entry["recommended_caps"],
        {},
    )
    assert_eq(
        "ledger-only seat explains vocabulary mismatch",
        unknown_entry["label_resolution"]["reason"],
        "ledger_account_not_declared_in_billing",
    )


def test_provider_qualified_account_aliases_do_not_merge():
    """The same local alias on OpenAI and xAI remains two budget lanes."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = []
    for idx in range(2):
        record = _build_record("codex", "blocked_session_limit", recent_iso, f"openai-{idx}")
        record["account"] = "shared"
        records.append(record)
    grok = _build_record("grok", "blocked_session_limit", recent_iso, "xai-0")
    grok["account"] = "shared"
    records.append(grok)

    counts = rp.pressure_per_provider(
        records,
        window_seconds=600,
        now_ts=now,
        pool_map=rp.agent_limit_pool_map(_real_billing_account_fixture()),
    )
    assert_eq(
        "provider-qualified aliases",
        counts,
        {"account:openai:shared": 2, "account:xai:shared": 1},
    )


def test_pressure_groups_aliased_labels():
    """3 records: codex (1), codex-acp (2) → openai provider gets count 3."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        _build_record("codex", "blocked_session_limit", recent_iso, "d1"),
        _build_record("codex-acp", "blocked_session_limit", recent_iso, "d2"),
        _build_record("codex-acp", "blocked_session_limit", recent_iso, "d3"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("openai counts both labels", counts.get("provider:openai"), 3)


def test_pressure_outside_window_excluded():
    """Records older than window_seconds are not counted."""
    now = time.time()
    old_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 1800))  # 30 min ago
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        _build_record("claude", "blocked_session_limit", old_iso, "d1"),
        _build_record("claude", "blocked_session_limit", recent_iso, "d2"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("anthropic-session window-filtered", counts.get("provider:anthropic-session"), 1)


def test_pressure_only_failures_counted():
    """Successful records don't add to pressure count."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        _build_record("claude", "complete", recent_iso, "d1"),
        _build_record("claude", "complete", recent_iso, "d2"),
        _build_record("claude", "blocked_session_limit", recent_iso, "d3"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("only blocked_session_limit counted", counts.get("provider:anthropic-session"), 1)


def test_pressure_missing_agent_field():
    """Records with missing agent field are skipped (not crash)."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        {"dispatch_id": "d1", "state": "blocked_session_limit", "updated_at": recent_iso},
        {"dispatch_id": "d2", "agent": None, "state": "blocked_session_limit", "updated_at": recent_iso},
        _build_record("claude", "blocked_session_limit", recent_iso, "d3"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("only the one valid record counted", counts.get("provider:anthropic-session"), 1)


def test_pressure_started_at_fallback():
    """When updated_at is absent, started_at is used for windowing."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        {"dispatch_id": "d1", "agent": "claude", "state": "blocked_session_limit", "started_at": recent_iso},
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("started_at fallback works", counts.get("provider:anthropic-session"), 1)


def test_pressure_mixed_providers_in_window():
    """Multiple providers in same window are counted independently."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        _build_record("claude", "blocked_session_limit", recent_iso, "d1"),
        _build_record("claude", "blocked_session_limit", recent_iso, "d2"),
        _build_record("codex", "blocked_session_limit", recent_iso, "d3"),
        _build_record("grok", "blocked_session_limit", recent_iso, "d4"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
    assert_eq("anthropic-session", counts.get("provider:anthropic-session"), 2)
    assert_eq("openai", counts.get("provider:openai"), 1)
    assert_eq("xai", counts.get("provider:xai"), 1)


def test_pressure_model_capacity_is_label_scoped():
    """Model-capacity failures count for the failing label, not its provider."""
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    state_dir = Path("/tmp") / f"goal-flight-test-model-capacity-{time.time_ns()}"
    status_dir = state_dir / "dispatch"
    status_dir.mkdir(parents=True, exist_ok=True)
    try:
        records = []
        for idx in range(3):
            status_path = status_dir / f"codex-{idx}.status.json"
            status_path.write_text(json.dumps({
                "error": "ERROR: Selected model is at capacity. Please try a different model.",
            }))
            records.append({
                "dispatch_id": f"codex-{idx}",
                "agent": "codex",
                "state": "failed",
                "updated_at": recent_iso,
                "status_path": str(status_path),
            })
        counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now)
        assert_eq("codex model capacity label key", counts.get("agent:codex"), 3)
        assert_eq("codex model capacity not provider-wide", counts.get("provider:openai"), None)
    finally:
        for p in status_dir.glob("*.json"):
            p.unlink()
        status_dir.rmdir()
        state_dir.rmdir()


# ----- recommend() -----

def test_recommend_below_threshold_empty():
    """Provider counts below threshold don't appear in providers_under_pressure."""
    out = rp.recommend({"provider:openai": 2}, {"codex": 10, "codex-acp": 10}, threshold=3)
    assert_eq("no providers under pressure", out["providers_under_pressure"], [])
    assert_eq("but providers_observed populated", out["providers_observed"], ["provider:openai"])


def test_recommend_above_threshold_halves_caps():
    """At threshold, recommended cap is current // 2 (floor 1)."""
    out = rp.recommend(
        {"provider:openai": 5},
        {
            "codex": 10,
            "codex-acp": 10,
            "codex-bash-tail": 10,
            "opencode": 10,
            "opencode-acp": 10,
            "opencode-bash-tail": 10,
        },
        threshold=3,
    )
    assert_eq("one provider", len(out["providers_under_pressure"]), 1)
    pup = out["providers_under_pressure"][0]
    assert_eq("provider key", pup["provider"], "openai")
    assert_eq("budget key", pup["budget_key"], "provider:openai")
    assert_eq("openai labels include bash-tail variants",
              sorted(pup["labels"]),
              ["codex", "codex-acp", "codex-bash-tail",
               "opencode", "opencode-acp", "opencode-bash-tail"])
    assert_eq("codex halved", pup["recommended_caps"]["codex"], 5)
    assert_eq("codex-acp halved", pup["recommended_caps"]["codex-acp"], 5)
    assert_eq("codex-bash-tail halved", pup["recommended_caps"]["codex-bash-tail"], 5)
    assert_eq("opencode halved", pup["recommended_caps"]["opencode"], 5)
    assert_eq("opencode-acp halved", pup["recommended_caps"]["opencode-acp"], 5)
    assert_eq("opencode-bash-tail halved", pup["recommended_caps"]["opencode-bash-tail"], 5)


def test_recommend_model_capacity_halves_only_affected_label():
    """agent:<label> pressure must not throttle sibling OpenAI labels."""
    out = rp.recommend(
        {"agent:codex": 3},
        {
            "codex": 10,
            "codex-acp": 10,
            "codex-bash-tail": 10,
            "opencode": 10,
            "opencode-acp": 10,
            "opencode-bash-tail": 10,
        },
        threshold=3,
    )
    assert_eq("one label pressure entry", len(out["providers_under_pressure"]), 1)
    pup = out["providers_under_pressure"][0]
    assert_eq("label pressure scope", pup["scope"], "agent")
    assert_eq("label budget key", pup["budget_key"], "agent:codex")
    assert_eq("provider retained for fallback context", pup["provider"], "openai")
    assert_eq("only codex label included", pup["labels"], ["codex"])
    assert_eq("only codex recommended cap", pup["recommended_caps"], {"codex": 5})


def test_recommend_cap_floor_one():
    """Caps already at 1 don't go to 0."""
    out = rp.recommend(
        {"provider:cursor": 4},
        {"cursor": 1, "cursor-agent": 1},
        threshold=3,
    )
    pup = out["providers_under_pressure"][0]
    assert_eq("cursor floor 1", pup["recommended_caps"]["cursor"], 1)
    assert_eq("cursor-agent floor 1", pup["recommended_caps"]["cursor-agent"], 1)


def test_recommend_fallback_providers_populated():
    """Each pressured provider includes the documented fallback chain."""
    out = rp.recommend({"provider:anthropic-session": 5}, {"claude": 5}, threshold=3)
    pup = out["providers_under_pressure"][0]
    fallback = pup["fallback_providers"]
    assert_true("fallback list non-empty", len(fallback) > 0)
    assert_true("fallback contains codex", "codex" in fallback)


def test_recommend_moonshot_fallback_providers_populated():
    """One Kimi account means Moonshot pressure requires cross-provider rerouting.
    The walkback covers the current handle and the legacy record label alike —
    both draw from the same Moonshot budget."""
    out = rp.recommend({"provider:moonshot": 3}, {"moonshot": 6, "kimi": 6}, threshold=3)
    pup = out["providers_under_pressure"][0]
    assert_eq("moonshot cap halved", pup["recommended_caps"], {"moonshot": 3, "kimi": 3})
    assert_eq("moonshot cross-provider fallback", pup["fallback_providers"], ["codex", "grok"])


def test_limit_pool_pressure_aggregation(tmp_path: Path | None = None):
    """Fleet billing map groups agent labels under limit_pool_id."""
    billing = {
        "schema": "goalflight.fleet.billing-accounts.v1",
        "schema_version": 1,
        "min_reader_version": 1,
        "accounts": [
            {
                "account_key": "openai/default",
                "limit_pool_id": "openai-default",
                "agent_labels": ["codex", "codex-acp"],
            }
        ],
    }
    pool_map = rp.agent_limit_pool_map(billing)
    now = time.time()
    recent_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now - 60))
    records = [
        _build_record("codex", "blocked_session_limit", recent_iso, "d1"),
        _build_record("codex-acp", "blocked_session_limit", recent_iso, "d2"),
    ]
    counts = rp.pressure_per_provider(records, window_seconds=600, now_ts=now, pool_map=pool_map)
    assert_eq("pool aggregation", counts.get("pool:openai-default"), 2)


# ----- collect_records() -----

def test_collect_records_empty_state_dir(tmp_path: Path | None = None):
    """Missing runs.d directory returns empty list, not crash."""
    state_dir = Path("/tmp") / f"goal-flight-test-empty-{int(time.time())}"
    # Don't create runs.d at all.
    assert_eq("no runs.d → empty list", rp.collect_records(state_dir), [])


def test_collect_records_reads_files():
    """Multiple JSON records under runs.d/ are read in sorted order."""
    state_dir = Path("/tmp") / f"goal-flight-test-collect-{int(time.time())}"
    runs = state_dir / "runs.d"
    runs.mkdir(parents=True, exist_ok=True)
    try:
        (runs / "a.json").write_text(json.dumps({"dispatch_id": "a", "agent": "codex"}))
        (runs / "b.json").write_text(json.dumps({"dispatch_id": "b", "agent": "claude"}))
        records = rp.collect_records(state_dir)
        assert_eq("two records", len(records), 2)
        agents = [r["agent"] for r in records]
        assert_eq("sorted by filename", agents, ["codex", "claude"])
    finally:
        for p in runs.glob("*.json"):
            p.unlink()
        runs.rmdir()
        state_dir.rmdir()


def test_collect_records_skips_record_deleted_after_listing():
    with tempfile.TemporaryDirectory() as td:
        runs = Path(td) / "runs.d"
        runs.mkdir()
        vanished = runs / "vanished.json"
        survivor = runs / "survivor.json"
        vanished.write_text('{"dispatch_id":"vanished"}', encoding="utf-8")
        survivor.write_text('{"dispatch_id":"survivor"}', encoding="utf-8")
        original = Path.read_text

        def delete_during_read(path, *args, **kwargs):
            if path == vanished:
                path.unlink()
                raise FileNotFoundError(path)
            return original(path, *args, **kwargs)

        Path.read_text = delete_during_read
        try:
            records = rp.collect_records(Path(td))
        finally:
            Path.read_text = original
        assert_eq("vanished row absent", records, [{"dispatch_id": "survivor"}])


def test_collect_records_rejects_malformed_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td)
        runs = state_dir / "runs.d"
        runs.mkdir()
        (runs / "broken.json").write_text("{", encoding="utf-8")
        try:
            rp.collect_records(state_dir)
        except rp.RatePressureInputError as exc:
            assert_true("malformed record named", "broken.json" in str(exc))
        else:
            raise AssertionError("malformed pressure record was silently skipped")


def test_collect_records_rejects_unreadable_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td)
        runs = state_dir / "runs.d"
        runs.mkdir()
        record = runs / "private.json"
        record.write_text(json.dumps({"dispatch_id": "limited"}), encoding="utf-8")
        os.chmod(record, 0o000)
        try:
            try:
                rp.collect_records(state_dir)
            except rp.RatePressureInputError as exc:
                assert_true("unreadable record named", "private.json" in str(exc))
            else:
                raise AssertionError("unreadable pressure record was silently skipped")
        finally:
            os.chmod(record, 0o600)


def test_cli_malformed_record_is_unavailable_not_zero() -> None:
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td)
        runs = state_dir / "runs.d"
        runs.mkdir()
        (runs / "broken.json").write_text("{", encoding="utf-8")
        buf = StringIO()
        with redirect_stdout(buf):
            code = rp.main(["--state-dir", str(state_dir), "--json"])
        payload = json.loads(buf.getvalue())
        assert_eq("malformed CLI exit", code, 2)
        assert_eq("malformed CLI available", payload["available"], False)
        assert_eq("malformed CLI count unknown", payload["records_examined"], None)
        assert_true("malformed CLI error named", "broken.json" in payload["error"])


# ----- runner -----

def test_coverage_audit_patterns_states_and_guards():
    """2026-06-10 coverage-audit fold: provider phrases, widened failure
    states, record.error + result_text carriers, and the self-referential
    blocked_capacity guard."""
    S = rp.detect_pressure_scope
    A = rp.ACCOUNT_RATE_LIMIT_SCOPE
    # new provider phrases classify on failure states
    assert_eq("429 prose", S({"state": "failed"}, {"error": "HTTP 429 Too Many Requests"}), A)
    assert_eq("insufficient_quota", S({"state": "failed"}, {"text_excerpt": "insufficient_quota: billing"}), A)
    assert_eq("overloaded blocked-state", S({"state": "blocked"}, {"text_excerpt": "anthropic overloaded_error (529)"}), A)
    assert_eq("session limit result_text", S({"state": "inconclusive_no_final"}, {"result_text": "You have reached your session limit"}), A)
    assert_eq("cursor settings block", S({"state": "failed"}, {"result_text": "Check your settings to continue"}), A)
    assert_eq("review-job stderr excerpt in record.error", S({"state": "failed", "error": {"stderr_excerpt": "provider blocked: Check your settings to continue"}}, None), A)
    # ledger record.error is a signal carrier even with no status file
    assert_eq("record.error carrier", S({"state": "failed", "error": "resource_exhausted"}, None), A)
    assert_eq("worker_dead record.error carrier", S({"state": "worker_dead", "error": {"tail_excerpt": "usage limit"}}, None), A)
    # goal-flight's OWN capacity gate must never count (self-referential
    # pressure would let our queueing falsely halve provider caps)
    assert_eq("blocked_capacity guard", S({"state": "blocked_capacity"}, {"error": "machine_worker_cap rate limit"}), None)
    # auth-blocked and successful dispatches stay excluded even with limit text
    assert_eq("blocked_auth excluded", S({"state": "blocked_auth"}, {"error": "429"}), None)
    assert_eq("complete excluded", S({"state": "complete"}, {"result_text": "rate limit discussion in a review"}), None)
    # 2026-06-16 fold — codex retry-exhaustion + xAI credit-exhaustion (new modes
    # not already caught by the "rate limit"/"429" substrings)
    assert_eq("codex exceeded-retry", S({"state": "failed"}, {"error": "stream error: exceeded retry limit"}), A)
    assert_eq("xai credits depleted", S({"state": "failed"}, {"result_text": "Your API requests will be automatically rejected once your prepaid credits are depleted."}), A)
    assert_eq("xai payment_required", S({"state": "failed"}, {"error": "402 payment_required"}), A)
    # credit-exhaustion text echoed in a SUCCESSFUL run must not false-positive
    assert_eq("credits text complete excluded", S({"state": "complete"}, {"result_text": "note: prepaid credits are depleted soon"}), None)


def test_detect_d012_poison_pair_patterns():
    """D012: bare 429/529/at-capacity prose must not false-positive; genuine HTTP
    429 and mixed 429+capacity must scope as account_rate_limit."""
    S = rp.detect_pressure_scope
    A = rp.ACCOUNT_RATE_LIMIT_SCOPE
    M = rp.MODEL_CAPACITY_SCOPE
    record = {"agent": "codex", "state": "failed"}

    assert_eq(
        "bare line-number 429 excluded",
        S(record, {"error": "Traceback at line 429 in module foo.py"}),
        None,
    )
    assert_eq(
        "bare request id 429 excluded",
        S(record, {"error": "request id=429 failed with TypeError"}),
        None,
    )
    assert_eq(
        "genuine HTTP 429 detected",
        S(record, {"error": "HTTP 429 Too Many Requests"}),
        A,
    )
    assert_eq(
        "mixed HTTP 429 + model capacity scopes account rate limit",
        S(record, {"error": "HTTP 429 Too Many Requests; Selected model is at capacity"}),
        A,
    )
    assert_eq(
        "bare at-capacity prose excluded",
        S(record, {"error": "The datacenter is at capacity for unrelated reasons"}),
        None,
    )
    assert_eq(
        "genuine model-capacity phrase still detected",
        S(record, {"error": "ERROR: Selected model is at capacity. Please try a different model."}),
        M,
    )


def _run_tests():
    failed = []
    passed = 0
    for name, fn in sorted(globals().items()):
        if not name.startswith("test_") or not callable(fn):
            continue
        try:
            fn()
            passed += 1
        except AssertionError as exc:
            failed.append((name, str(exc)))
        except Exception as exc:
            failed.append((name, f"{type(exc).__name__}: {exc}"))
    return passed, failed


if __name__ == "__main__":
    passed, failed = _run_tests()
    if failed:
        print(f"FAIL  tests/python/test_goalflight_rate_pressure.py ({len(failed)} failed of {passed + len(failed)})")
        for name, err in failed:
            print(f"  - {name}: {err}")
        sys.exit(1)
    print(f"PASS  tests/python/test_goalflight_rate_pressure.py ({passed} assertions)")
