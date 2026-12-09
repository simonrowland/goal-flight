"""Machine-local capacity override conf (capacity.local.json).

Per-machine concurrency tuning must live in a gitignored local conf, not in the
committed baseline (which would export one operator's settings to every user of
the skill). These cases verify that:

  - an absent/malformed conf degrades to the committed baseline (never raises),
  - a present conf merges agent_caps/agent_rss_mb over the baseline,
  - hard_cap + operating_total flow through goalflight_capacity, and the explicit
    GOALFLIGHT_CAPACITY_MAX_TOTAL env var still wins over the conf.

Each case drives GOALFLIGHT_CAPACITY_CONF at a temp path and reloads the leaf
module, so nothing here reads the operator's real ~/.goal-flight/capacity.local.json.
Repo convention: case_* functions invoked by main(), run as `python <file>.py`.
"""

from __future__ import annotations

import importlib
import json
import os
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import goalflight_agent_limits as limits  # noqa: E402


def _reload_limits(conf_path: str | None):
    if conf_path is None:
        # A guaranteed-unique path that does NOT exist: mkstemp then unlink, so
        # the loader falls back to the committed baseline hermetically (never
        # races a stale fixed-name file).
        fd, absent = tempfile.mkstemp(prefix="capacity-absent-", suffix=".json")
        os.close(fd)
        os.unlink(absent)
        os.environ["GOALFLIGHT_CAPACITY_CONF"] = absent
    else:
        os.environ["GOALFLIGHT_CAPACITY_CONF"] = conf_path
    return importlib.reload(limits)


def _write_conf(body: str) -> str:
    fd, path = tempfile.mkstemp(prefix="capacity-local-", suffix=".json")
    with os.fdopen(fd, "w") as fh:
        fh.write(body)
    return path


def case_absent_conf_keeps_committed_baseline() -> None:
    mod = _reload_limits(None)
    assert mod.LOCAL_OVERRIDES == {}, mod.LOCAL_OVERRIDES
    assert mod.DEFAULT_AGENT_CAPS["grok"] == 30
    assert mod.DEFAULT_AGENT_CAPS["codex"] == 18
    assert mod.account_cap("grok", "new-account") == 50
    assert mod.local_hard_cap(40) == 40
    assert mod.local_operating_total() is None


def case_conf_overrides_merge_over_baseline() -> None:
    path = _write_conf(
        json.dumps(
            {
                "hard_cap": 75,
                "operating_total": 75,
                "agent_caps": {"grok": 60, "codex": 15, "codex-acp": 15},
                "account_caps": {"codex": {"000001": 30, "default": 24}},
                "model_weights": {
                    "codex": {
                        "gpt-5.6-luna": 0.25,
                        "unbounded": "1e309",
                        "not-a-number": "NaN",
                    }
                },
                "agent_rss_mb": {"grok": 250},
            }
        )
    )
    try:
        mod = _reload_limits(path)
        assert mod.DEFAULT_AGENT_CAPS["grok"] == 60
        assert mod.DEFAULT_AGENT_CAPS["codex"] == 15
        assert mod.DEFAULT_AGENT_CAPS["codex-acp"] == 15
        # A cap not named in the conf keeps its baseline.
        assert mod.DEFAULT_AGENT_CAPS["claude"] == 5
        assert mod.AGENT_RSS_MB["grok"] == 250
        assert mod.account_cap("codex", "000001") == 30
        assert mod.account_cap("codex", "new-account") == 24
        assert mod.model_weight("codex", "gpt-5.6-luna") == 0.25
        assert mod.model_weight("codex", "max-model") == 1.0
        assert mod.model_weight("codex", "unbounded") == 1.0
        assert mod.model_weight("codex", "not-a-number") == 1.0
        assert mod.local_hard_cap(40) == 75
        assert mod.local_operating_total() == 75
    finally:
        os.unlink(path)


def case_zero_named_account_cap_is_preserved_but_default_zero_is_ignored() -> None:
    path = _write_conf(
        json.dumps(
            {"account_caps": {"codex": {"zero-seat": 0, "default": 0}}}
        )
    )
    try:
        mod = _reload_limits(path)
        assert mod.ACCOUNT_CAPS == {"codex": {"zero-seat": 0}}
        assert mod.account_cap("codex", "zero-seat") == 0
        assert mod.account_cap("codex", "new-account") == 18
        assert mod.account_cap("codex", "default") == 18
    finally:
        os.unlink(path)


def case_refused_models_are_optional_and_case_insensitive() -> None:
    mod = _reload_limits(None)
    assert mod.model_refusal("gpt-5.6-luna") is None

    path = _write_conf(
        json.dumps({"refused_models": {"gpt-5.6-luna": "gpt-6-luna"}})
    )
    try:
        mod = _reload_limits(path)
        assert mod.model_refusal("GPT-5.6-LUNA") == (
            "gpt-5.6-luna",
            "gpt-6-luna",
        )
        assert mod.model_refusal("gpt-5.6-luna-high") is None
    finally:
        os.unlink(path)
        _reload_limits(None)


def case_agent_model_allowlist_is_optional() -> None:
    mod = _reload_limits(None)
    assert mod.agent_model_allowlist("cursor") is None

    path = _write_conf(
        json.dumps(
            {
                "agent_model_allow": {
                    "cursor": ["grok-*", "cursor-grok-*", "kimi-k3-*"]
                }
            }
        )
    )
    try:
        mod = _reload_limits(path)
        assert mod.agent_model_allowlist("cursor") == (
            "grok-*",
            "cursor-grok-*",
            "kimi-k3-*",
        )
        assert mod.agent_model_allowlist("codex") is None
    finally:
        os.unlink(path)
        _reload_limits(None)


def case_conf_operating_cap_flows_through_capacity() -> None:
    path = _write_conf(json.dumps({"hard_cap": 75, "operating_total": 75}))
    old_env = os.environ.pop("GOALFLIGHT_CAPACITY_MAX_TOTAL", None)
    try:
        _reload_limits(path)
        import goalflight_capacity as cap

        cap = importlib.reload(cap)
        assert cap.DEFAULT_HARD_CAP == 75
        # >64GB box: conf operating_total governs; hard_cap lifts the raw ceiling.
        assert cap.operating_cap_for_ram(128 * 1024, raw_ceiling=75) == 75
        # Explicit env override still wins over the conf.
        os.environ["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = "12"
        assert cap.operating_cap_for_ram(128 * 1024, raw_ceiling=75) == 12
    finally:
        os.environ.pop("GOALFLIGHT_CAPACITY_MAX_TOTAL", None)
        if old_env is not None:
            os.environ["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = old_env
        os.unlink(path)
        _reload_limits(None)
        import goalflight_capacity as cap

        importlib.reload(cap)


def case_worker_rss_ceiling_uses_config_env_and_ram_default() -> None:
    path = _write_conf(json.dumps({"worker_rss_ceiling_mb": 77}))
    old_env = os.environ.pop("GOALFLIGHT_WORKER_RSS_CEILING_MB", None)
    try:
        _reload_limits(path)
        import goalflight_capacity as cap

        cap = importlib.reload(cap)
        assert cap.worker_rss_ceiling_mb() == 77
        os.environ["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = "91"
        assert cap.worker_rss_ceiling_mb() == 91
        os.environ.pop("GOALFLIGHT_WORKER_RSS_CEILING_MB", None)
        os.unlink(path)
        _reload_limits(None)
        cap = importlib.reload(cap)
        cap.detect_ram_mb = lambda: 128 * 1024
        assert cap.worker_rss_ceiling_mb() == 6 * 1024
        cap.detect_ram_mb = lambda: 8 * 1024
        assert cap.worker_rss_ceiling_mb() == 4 * 1024
    finally:
        os.environ.pop("GOALFLIGHT_WORKER_RSS_CEILING_MB", None)
        if old_env is not None:
            os.environ["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = old_env
        if os.path.exists(path):
            os.unlink(path)
        _reload_limits(None)
        import goalflight_capacity as cap

        importlib.reload(cap)


def case_malformed_conf_degrades_to_baseline() -> None:
    path = _write_conf("{ not valid json ]")
    try:
        mod = _reload_limits(path)
        assert mod.LOCAL_OVERRIDES == {}
        assert mod.DEFAULT_AGENT_CAPS["grok"] == 30
    finally:
        os.unlink(path)


def case_non_positive_and_nonint_cap_values_ignored() -> None:
    path = _write_conf(
        json.dumps({"agent_caps": {"grok": 0, "codex": "lots", "claude": 7}})
    )
    try:
        mod = _reload_limits(path)
        assert mod.DEFAULT_AGENT_CAPS["grok"] == 30  # 0 rejected
        assert mod.DEFAULT_AGENT_CAPS["codex"] == 18  # non-int rejected
        assert mod.DEFAULT_AGENT_CAPS["claude"] == 7  # valid applied
    finally:
        os.unlink(path)


def case_retired_handle_conf_key_tunes_successor_lane() -> None:
    """A pre-rename machine profile keyed by the retired handle keeps tuning
    the same lane: "kimi" overrides land on the moonshot pool, not a dead key."""
    path = _write_conf(
        json.dumps({"agent_caps": {"kimi": 12}, "agent_rss_mb": {"kimi": 512}})
    )
    try:
        mod = _reload_limits(path)
        assert mod.DEFAULT_AGENT_CAPS["moonshot"] == 12
        assert "kimi" not in mod.DEFAULT_AGENT_CAPS
        assert mod.AGENT_RSS_MB["moonshot"] == 512
        assert "kimi" not in mod.AGENT_RSS_MB
    finally:
        os.unlink(path)
        _reload_limits(None)


def case_malformed_project_allowlist_refuses_every_account() -> None:
    root = Path(tempfile.mkdtemp(prefix="allowlisted-project-"))
    path = _write_conf(
        json.dumps(
            {
                "account_project_allowlist": {
                    "grok": {"restricted": [str(root)], "malformed": "no-list"}
                }
            }
        )
    )
    try:
        mod = _reload_limits(path)
        for account in ("restricted", "unrestricted", "malformed"):
            try:
                mod.account_project_allowlist("grok", account)
            except mod.AccountProjectAllowlistConfigError:
                continue
            raise AssertionError(
                f"malformed allowlist did not refuse account {account!r}"
            )
    finally:
        os.unlink(path)
        os.rmdir(root)
        _reload_limits(None)

    unreadable = Path(tempfile.mkdtemp(prefix="capacity-conf-directory-"))
    try:
        mod = _reload_limits(str(unreadable))
        try:
            mod.account_project_allowlist("grok", "unknown")
        except mod.AccountProjectAllowlistConfigError as exc:
            assert "could not be read" in str(exc)
        else:
            raise AssertionError("unreadable allowlist config was accepted")
    finally:
        os.rmdir(unreadable)
        _reload_limits(None)


def case_unknown_engine_and_malformed_allowlist_values_fail_closed() -> None:
    with tempfile.TemporaryDirectory(prefix="allowlist-root-") as temp:
        root = Path(temp)
        accepted = []
        for value in (
            {"Grok": {"restricted": [str(root)]}},
            {"future-engine": {"restricted": [str(root)]}},
            {"grok": "not-an-engine-map"},
            {"grok": {"restricted": [None]}},
            {"grok": {"restricted": [7]}},
            {"grok": {"restricted": ["relative/path"]}},
        ):
            path = _write_conf(json.dumps({"account_project_allowlist": value}))
            try:
                try:
                    mod = _reload_limits(path)
                except limits.AccountProjectAllowlistConfigError:
                    pass
                else:
                    try:
                        mod.account_project_allowlist("grok", "restricted")
                    except mod.AccountProjectAllowlistConfigError:
                        pass
                    else:
                        accepted.append(value)
            finally:
                os.unlink(path)
        _reload_limits(None)
        assert not accepted, (
            f"malformed or unrecognised allowlists were accepted: {accepted!r}"
        )


def main() -> None:
    try:
        case_absent_conf_keeps_committed_baseline()
        case_conf_overrides_merge_over_baseline()
        case_zero_named_account_cap_is_preserved_but_default_zero_is_ignored()
        case_refused_models_are_optional_and_case_insensitive()
        case_agent_model_allowlist_is_optional()
        case_conf_operating_cap_flows_through_capacity()
        case_worker_rss_ceiling_uses_config_env_and_ram_default()
        case_malformed_conf_degrades_to_baseline()
        case_non_positive_and_nonint_cap_values_ignored()
        case_retired_handle_conf_key_tunes_successor_lane()
        case_malformed_project_allowlist_refuses_every_account()
        case_unknown_engine_and_malformed_allowlist_values_fail_closed()
    finally:
        # Restore baseline module state for any later import in the same process.
        _reload_limits(None)
    print("test_capacity_local_conf: all cases passed")


if __name__ == "__main__":
    main()
