#!/usr/bin/env python3
"""Shared agent capacity defaults for goal-flight.

Pure leaf module: imports neither goalflight_capacity nor goalflight_rate_pressure.

Also hosts the agent-handle plumbing: ``normalize_agent``, the retired-handle
legacy mapping (``LEGACY_AGENT_HANDLES`` / ``canonical_agent_label`` /
``moonshot_family``) consulted by RECORD-READING paths, and ``cap_pool``.
Input validation (dispatch presets, capacity acquire) must not canonicalize.

The values below are the *committed generic baseline*. They are deliberately
conservative-by-scaling: the machine-global operating cap in goalflight_capacity
is RAM-tiered, so on a small box these high per-agent caps are never reached.
A single operator's aggressive tuning for a specific big box must NOT be baked
into this tracked file (that would export one machine's settings to every user).
Per-machine tuning lives in a gitignored local conf loaded at import time -- see
``load_local_overrides`` at the bottom of this module.
"""

from __future__ import annotations

import json
import math
import os
from pathlib import Path

# grok RSS re-measured live 2026-07-01 (128GB M5, operator flag): a running grok
# worker is ~144MB self-RSS and ~200-390MB counting its node/MCP child tree, vs
# the original 111MB. Set to 200 (tree-inclusive, matching codex's tree-ish 386).
# Immaterial to the RAM ceiling on this box (129GB budget) but keeps the RSS
# budget honest; the binding grok constraint is the provider cap, not RAM.
AGENT_RSS_MB = {
    "grok": 200,
    "grok-acp": 200,
    "grok-code": 200,
    "grok-research": 200,
    "codex": 386,
    "codex-acp": 386,
    "moonshot": 386,
    "muse": 386,
    "claude": 614,
    "claude-code-cli-acp": 614,
    "cursor": 1203,
    "cursor-agent": 1203,
    "opencode": 386,
    "opencode-acp": 386,
    "opencode-bash-tail": 386,
}

# Per-agent concurrency caps, machine-global across goal-flight sessions.
# Sized to support multi-session parallel work. Adaptive busy-signal walkback
# reduces effective caps at acquire time when recent dispatch-ledger failures
# show provider pressure. Static caps remain starting defaults; adaptive caps
# are transient and never mutate this map or capacity.json.
DEFAULT_AGENT_CAPS = {
    # cursor-agent talks to Cursor's cloud backend, which is slow: a trivial prompt
    # takes roughly 34s solo and 57s at 3-concurrent, with the process blocked on
    # the network. It runs concurrently reliably up to about 3; at 5, mid-stream
    # gaps exceed the heartbeat wedge window. cursor and cursor-agent share one
    # Cursor subscription budget.
    "cursor": 3,
    "cursor-agent": 3,
    "opencode": 10,
    "opencode-acp": 10,
    "opencode-bash-tail": 10,
    # claude-code-cli-acp PTY-drives the interactive Claude TUI and tails the
    # session transcript with a 120s per-turn timeout. The startup gate serializes
    # the spawn/handshake window, so concurrent turns are safe and the count cap
    # can stay at 5.
    "claude": 5,
    "claude-code-cli-acp": 5,
    # codex and grok caps are intentionally high; adaptive walkback halves
    # effective caps on real provider rejections.
    # grok pool cap raised 20->30 (2026-07-01, operator-requested): heavy grok
    # prompt volume on a 128GB/18-core M5 with zero observed provider pressure
    # (1118-record ledger sweep clean) and grok worker RSS only ~200MB, so RAM is
    # not the bound. NOTE: grok(30)+codex(18)=48 > the shared global operating
    # cap (32), so grok reaches 30 only when codex is light; the global cap still
    # arbitrates joint load. Same "workers are network-bound, not CPU-bound"
    # reasoning as the 2026-06-16 global 20->32 bump.
    "codex": 18,
    "codex-acp": 18,
    "moonshot": 6,
    # Keep a new subscription lane conservative until its owner exposes a
    # measured concurrency limit; adaptive pressure can lower this further.
    "muse": 4,
    "grok": 30,
    "grok-acp": 30,
    "grok-code": 30,
    "grok-research": 30,
    # Gateway orchestrators: lower cap, longer orchestration latency.
    "herm-worker": 2,
    "cla-worker": 2,
    "paperclip": 2,
}

# Per-account provider policy is separate from the generic per-pool worker cap.
# Operators may override this through account_caps.default in the machine-local
# capacity profile without changing the committed pool baseline.
DEFAULT_ACCOUNT_CAPS = {
    "grok": 50,
}

# Bash-tail and dispatch presets that share one engine/provider concurrency budget.
AGENT_CAP_POOL: dict[str, str] = {
    "codex-acp": "codex",
    "grok-code": "grok",
    "grok-research": "grok",
    "grok-acp": "grok",
    "grok-bash-tail": "grok",
}


def normalize_agent(agent: str) -> str:
    return agent.strip().casefold()


# Retired dispatch handles -> successor handle. Ledgers, leases, and status
# files written before a rename carry the old label forever, so RECORD-READING
# paths (rendering, reconciliation, marker quirks, capacity accounting, usage
# evidence) map the old label onto its successor here -- old records mean the
# successor family. INPUT paths (dispatch preset validation, capacity acquire)
# must NOT consult this map: new input under the retired handle fails with the
# normal unknown-agent error, which is the migration mechanism.
LEGACY_AGENT_HANDLES = {"kimi": "moonshot"}


def canonical_agent_label(agent: object) -> str:
    """Record-reading boundary: normalize and map retired handles to successors."""
    label = normalize_agent(str(agent or ""))
    return LEGACY_AGENT_HANDLES.get(label, label)


def moonshot_family(agent: object) -> bool:
    """True when a label -- new input or legacy record value -- names the
    Moonshot (kimi CLI) worker family. Drives the kimi-output marker dialect
    for both new ``moonshot`` dispatches and legacy ``kimi`` records."""
    return canonical_agent_label(agent) == "moonshot"


def cap_pool(agent: str) -> str:
    """Map agent label to the shared capacity pool key."""
    agent = canonical_agent_label(agent)
    return AGENT_CAP_POOL.get(agent, agent)


# --------------------------------------------------------------------------- #
# Machine-local capacity overrides (per-operator, gitignored, NOT committed).  #
#                                                                              #
# Concurrency headroom is a property of the *machine*, not of the repo: an     #
# always-on 128GB Studio and a 16GB laptop want very different caps. Baking    #
# one operator's numbers into the tracked defaults above would ship those      #
# settings to every user of the skill. Instead, per-machine tuning lives in a  #
# small JSON file loaded here at import time and merged over the committed      #
# baseline. Absent file -> baseline stands (the common case for a fresh user). #
#                                                                              #
# Resolution order for the conf path:                                          #
#   1. $GOALFLIGHT_CAPACITY_CONF (explicit path; also how tests isolate)       #
#   2. ~/.goal-flight/capacity.local.json (durable, machine-global, outside    #
#      any repo -> inherently git-invisible; the state dir under $TMPDIR is     #
#      wiped on reboot and is the wrong home for durable tuning)               #
#                                                                              #
# Recognized keys (all optional):                                              #
#   "agent_caps":   {agent: int}  merged over DEFAULT_AGENT_CAPS               #
#   "account_caps": {vendor: {account: int, "default": int}}                 #
#                    per-account caps; the vendor default handles new accounts #
#   "account_project_allowlist": {engine: {account: [absolute roots]}}       #
#                    absent accounts are unrestricted; present accounts fail  #
#                    closed unless the canonical project root is listed        #
#   "model_weights": {vendor: {model: number}}                                #
#                    optional slot weights; omitted models weigh 1.0             #
#   "agent_rss_mb": {agent: int}  merged over AGENT_RSS_MB                      #
#   "worker_rss_ceiling_mb": int  per-worker watcher RSS ceiling                #
#   "scratch_soft_budget_gib": number  watcher soft scratch budget             #
#   "scratch_hard_budget_gib": number  watcher hard scratch budget             #
#   "refused_models": {model: replacement|null}  operator launch policy         #
#   "agent_model_allow": {agent: [glob, ...]}  optional model allowlists        #
#   "hard_cap":     int           raw ceiling for goalflight_capacity          #
#   "operating_total"|"max_total": int  persistent machine operating cap       #
#      (equivalent to $GOALFLIGHT_CAPACITY_MAX_TOTAL but durable; the explicit  #
#      env var and CLI --max-total still win)                                   #
#   "dispatch_gc_enabled": true  allow periodic dispatch scratch/tail cleanup  #
#      (default false; review the report before enabling)                       #
# --------------------------------------------------------------------------- #


def _local_conf_path() -> Path:
    raw = os.environ.get("GOALFLIGHT_CAPACITY_CONF", "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".goal-flight" / "capacity.local.json"


LOCAL_OVERRIDES_LOAD_ERROR: str | None = None
ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR: str | None = None


class AccountProjectAllowlistConfigError(ValueError):
    """A present project allowlist cannot safely admit the requested account."""


class AccountIdentityError(ValueError):
    """An account cannot be resolved to its configured credential identity."""


ACCOUNT_PROJECT_ENGINES = frozenset({"grok"})
ACCOUNT_IDENTITY_ENGINES = frozenset({"codex", "grok", "cursor"})


def _validate_project_allowlist_config(data: dict) -> str | None:
    if "account_project_allowlist" not in data:
        return None
    configured = data["account_project_allowlist"]
    if not isinstance(configured, dict):
        return "account_project_allowlist must be an object"
    for engine, accounts in configured.items():
        if engine != "grok":
            raise AccountProjectAllowlistConfigError(
                "account_project_allowlist supports Grok accounts only; "
                f"configured engine {engine!r} is invalid"
            )
        if not isinstance(accounts, dict):
            return "account_project_allowlist['grok'] must be an object"
        for account, roots in accounts.items():
            if (
                not isinstance(account, str)
                or not account
                or account != account.strip()
                or account in {".", ".."}
                or "\\" in account
            ):
                return "account_project_allowlist['grok'] contains an invalid account key"
            if not isinstance(roots, list) or any(
                not isinstance(root, str)
                or not root.strip()
                or not Path(root.strip()).expanduser().is_absolute()
                for root in roots
            ):
                return (
                    f"account_project_allowlist['grok'][{account!r}] must be a list "
                    "of non-empty absolute paths"
                )
    return None


def load_local_overrides(path: Path | None = None) -> dict:
    """Return machine-local capacity overrides, retaining model-policy errors."""
    global LOCAL_OVERRIDES_LOAD_ERROR, ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR
    LOCAL_OVERRIDES_LOAD_ERROR = None
    ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR = None
    conf_path = path if path is not None else _local_conf_path()
    if conf_path == Path(os.devnull):
        return {}
    try:
        raw = conf_path.read_text()
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        LOCAL_OVERRIDES_LOAD_ERROR = (
            f"capacity config error: local capacity config could not be read "
            f"({type(exc).__name__})"
        )
        return {}
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, ValueError):
        LOCAL_OVERRIDES_LOAD_ERROR = "capacity config error: local capacity config is invalid JSON"
        return {}
    if not isinstance(data, dict):
        LOCAL_OVERRIDES_LOAD_ERROR = "capacity config error: local capacity config root must be an object"
        return {}
    ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR = _validate_project_allowlist_config(data)
    return data


def local_overrides_load_error() -> str | None:
    return LOCAL_OVERRIDES_LOAD_ERROR


def grok_project_restrictions_present() -> bool:
    """Whether the loaded profile contains, or may contain, Grok restrictions."""
    configured = LOCAL_OVERRIDES.get("account_project_allowlist")
    return bool(
        LOCAL_OVERRIDES_LOAD_ERROR
        or ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR
        or isinstance(configured, dict) and configured.get("grok")
    )


def configured_account_names(engine: str) -> tuple[str, ...]:
    """Return configured credential directory names for one account engine."""
    root = Path.home() / ".goal-flight" / "accounts"
    try:
        children = sorted(
            (child for child in root.iterdir() if child.is_dir()),
            key=lambda path: path.name,
        )
    except OSError:
        return ()
    return tuple(child.name for child in children if (child / engine).exists())


def account_identity(
    engine: str,
    *,
    account: object | None = None,
    environment: dict[str, str] | None = None,
) -> tuple[int, int] | None:
    """Return (device, inode) for the credential directory used by an account.

    Grok identities are the resolved ``.grok`` directories, so path aliases,
    symlinks, case changes, and Unicode normalization variants share policy.
    """
    if engine != "grok":
        return None
    env = environment or {}
    raw = str(account or "").strip()
    if environment is not None:
        home = str(env.get("HOME") or Path.home())
        grok_home = str(env.get("GROK_HOME") or "").strip()
        if grok_home:
            raw_path = grok_home
        else:
            raw_path = str(Path(home) / ".grok")
    elif raw in {"", "default", "host"}:
        raw_path = str(Path.home() / ".grok")
    else:
        raw_path = str(Path.home() / ".goal-flight" / "accounts" / raw / "grok" / ".grok")
    if raw_path == "~":
        raw_path = str(Path(env.get("HOME") or Path.home()))
    elif raw_path.startswith("~/"):
        raw_path = str(Path(env.get("HOME") or Path.home()) / raw_path[2:])
    try:
        resolved = os.path.realpath(os.path.expanduser(raw_path))
        info = os.stat(resolved)
    except (OSError, ValueError):
        return None
    if not os.path.isdir(resolved):
        return None
    return (int(info.st_dev), int(info.st_ino))


def canonical_account_identity(
    engine: str,
    account: object,
    *,
    require_configured: bool = False,
) -> str:
    """Resolve one account spelling to its configured filesystem identity.

    Capacity callers may ask about a not-yet-created account and retain the
    configured default cap. Launch callers validate the account's home before
    credential use. Both reject any spelling that could resolve through the
    filesystem to a configured credential directory.
    """
    name = str(account or "")
    if name in {"", "default", "host"}:
        return name or "default"
    if engine == "grok":
        identity = account_identity(engine, account=name)
        if identity is not None:
            for configured_name in configured_account_names(engine):
                if account_identity(engine, account=configured_name) == identity:
                    return configured_name
            if require_configured:
                raise AccountIdentityError(
                    f"account {name!r} is not a configured Grok credential identity"
                )
        elif require_configured:
            raise AccountIdentityError(
                f"account {name!r} has no resolvable Grok credential directory"
            )
        if "/" in name or "\\" in name:
            raise AccountIdentityError(
                f"account {name!r} does not resolve to a configured Grok credential identity"
            )
        return name
    if engine not in ACCOUNT_IDENTITY_ENGINES:
        return name

    configured = configured_account_names(engine)
    if name in configured:
        return name
    if any(name.casefold() == candidate.casefold() for candidate in configured):
        raise AccountIdentityError(
            f"account name {name!r} must exactly match the configured "
            f"{engine} account name (case-sensitive)"
        )
    if (
        name != name.strip()
        or name in {".", ".."}
        or "/" in name
        or "\\" in name
    ):
        raise AccountIdentityError(
            f"account name {name!r} must be a plain configured {engine} account name"
        )
    if require_configured:
        raise AccountIdentityError(
            f"account name {name!r} is not a configured {engine} account"
        )
    return name


def account_project_allowlist(
    engine: str,
    account: str | None = None,
    *,
    environment: dict[str, str] | None = None,
) -> tuple[str, ...] | None:
    """Return roots attached to the account's Grok credential identity."""
    if LOCAL_OVERRIDES_LOAD_ERROR:
        raise AccountProjectAllowlistConfigError(LOCAL_OVERRIDES_LOAD_ERROR)
    if ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR:
        raise AccountProjectAllowlistConfigError(ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR)
    if "account_project_allowlist" not in LOCAL_OVERRIDES:
        return None
    configured = LOCAL_OVERRIDES["account_project_allowlist"]
    if not isinstance(configured, dict):
        raise AccountProjectAllowlistConfigError("account_project_allowlist must be an object")
    schema_error = _validate_project_allowlist_config(LOCAL_OVERRIDES)
    if schema_error:
        raise AccountProjectAllowlistConfigError(schema_error)
    engine_key = str(engine or "")
    if engine_key != "grok":
        if engine_key in configured:
            raise AccountProjectAllowlistConfigError(
                "account_project_allowlist supports Grok accounts only"
            )
        return None
    accounts = configured.get("grok")
    if not accounts:
        return None
    identity = account_identity(
        "grok", account=account, environment=environment if environment is not None else None
    )
    if identity is None:
        raise AccountProjectAllowlistConfigError(
            f"cannot resolve Grok credential identity for account {account!r}"
        )
    known = identity == account_identity("grok", account="default") or any(
        identity == account_identity("grok", account=name)
        for name in configured_account_names("grok")
    )
    if not known:
        raise AccountProjectAllowlistConfigError(
            f"unrecognised Grok credential directory for account {account!r}"
        )
    matching: list[list[str]] = []
    for configured_account, roots in accounts.items():
        configured_identity = account_identity("grok", account=configured_account)
        if configured_identity is None:
            raise AccountProjectAllowlistConfigError(
                f"account_project_allowlist['grok'][{configured_account!r}] "
                "does not name a resolvable Grok credential directory"
            )
        if configured_identity == identity:
            matching.append([os.path.realpath(os.path.expanduser(root.strip())) for root in roots])
    if not matching:
        return None
    allowed = set(matching[0])
    for roots in matching[1:]:
        allowed.intersection_update(roots)
    return tuple(sorted(allowed))


def _merge_int_map(target: dict, override: object) -> None:
    if not isinstance(override, dict):
        return
    for key, value in override.items():
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed > 0:
            # Canonicalize so a pre-rename machine profile keyed by a retired
            # handle (e.g. "kimi") keeps tuning the same lane ("moonshot").
            target[canonical_agent_label(str(key))] = parsed


LOCAL_OVERRIDES = load_local_overrides()


class CapacityPolicyConfigError(ValueError):
    """A present operator model policy has an invalid shape."""


def model_refusal(model: object) -> tuple[str, str | None] | None:
    """Return the configured refused model and replacement, if any."""
    if "refused_models" not in LOCAL_OVERRIDES:
        return None
    refused_models = LOCAL_OVERRIDES.get("refused_models")
    if not isinstance(refused_models, dict):
        raise CapacityPolicyConfigError(
            "capacity config error: refused_models must be an object"
        )
    if not isinstance(model, str):
        return None
    model_id = model.strip().casefold()
    for refused, replacement in refused_models.items():
        if not isinstance(refused, str) or not refused.strip():
            raise CapacityPolicyConfigError(
                "capacity config error: refused_models keys must be non-empty strings"
            )
        if refused.strip().casefold() != model_id:
            continue
        if replacement is not None and not isinstance(replacement, str):
            raise CapacityPolicyConfigError(
                "capacity config error: replacement must be a string or null"
            )
        suggestion = replacement.strip() if isinstance(replacement, str) else ""
        return refused.strip().casefold(), suggestion or None
    return None


def agent_model_allowlist(agent: object) -> tuple[str, ...] | None:
    """Return configured model globs for an agent, or None when unrestricted."""
    if "agent_model_allow" not in LOCAL_OVERRIDES:
        return None
    allowlists = LOCAL_OVERRIDES.get("agent_model_allow")
    if not isinstance(allowlists, dict):
        raise CapacityPolicyConfigError(
            "capacity config error: agent_model_allow must be an object"
        )
    label = normalize_agent(str(agent or "").strip())
    for configured_agent, configured in allowlists.items():
        if not isinstance(configured_agent, str) or not configured_agent.strip():
            raise CapacityPolicyConfigError(
                "capacity config error: agent_model_allow keys must be non-empty strings"
            )
        if normalize_agent(configured_agent) != label:
            continue
        if not isinstance(configured, list):
            raise CapacityPolicyConfigError(
                f"capacity config error: agent_model_allow[{label}] must be a list"
            )
        patterns: list[str] = []
        for pattern in configured:
            if not isinstance(pattern, str) or not pattern.strip():
                raise CapacityPolicyConfigError(
                    f"capacity config error: agent_model_allow[{label}] entries must be non-empty strings"
                )
            patterns.append(pattern.strip())
        return tuple(patterns)
    return None


# Snapshot the committed baseline BEFORE local overrides are merged in place:
# seeding a fresh machine must plant the shipped defaults, not whatever this
# particular box happens to have been hand-tuned to.
COMMITTED_AGENT_CAPS = dict(DEFAULT_AGENT_CAPS)
_merge_int_map(DEFAULT_AGENT_CAPS, LOCAL_OVERRIDES.get("agent_caps"))
_merge_int_map(AGENT_RSS_MB, LOCAL_OVERRIDES.get("agent_rss_mb"))


def _canonical_pool(value: object) -> str:
    """Normalize a vendor/agent label to the capacity vendor key."""
    return cap_pool(normalize_agent(str(value or "")))


def _merge_account_caps(target: dict[str, dict[str, int]], override: object) -> None:
    """Merge account caps while accepting both nested and flat local shapes."""
    if not isinstance(override, dict):
        return
    for vendor, accounts in override.items():
        if isinstance(accounts, dict):
            vendor_key = _canonical_pool(vendor)
            if not vendor_key:
                continue
            bucket = target.setdefault(vendor_key, {})
            for account, value in accounts.items():
                try:
                    parsed = int(value)
                except (TypeError, ValueError):
                    continue
                account_key = str(account).strip()
                if account_key and (parsed > 0 or (parsed == 0 and account_key != "default")):
                    bucket[account_key] = parsed
            continue
        # Also accept {"vendor:account": 30}; this keeps hand-written local
        # profiles easy to migrate without making it the documented shape.
        try:
            parsed = int(accounts)
        except (TypeError, ValueError):
            continue
        text = str(vendor).strip()
        if parsed < 0 or ":" not in text:
            continue
        vendor_name, account = text.split(":", 1)
        vendor_key = _canonical_pool(vendor_name)
        if vendor_key and account.strip() and (parsed > 0 or account.strip() != "default"):
            target.setdefault(vendor_key, {})[account.strip()] = parsed


def _merge_model_weights(
    target: dict[str, dict[str, float]], override: object
) -> None:
    """Merge positive model slot weights from the machine-local profile."""
    if not isinstance(override, dict):
        return
    for vendor, models in override.items():
        vendor_key = _canonical_pool(vendor) if vendor != "*" else "*"
        if isinstance(models, dict):
            bucket = target.setdefault(vendor_key, {})
            for model, value in models.items():
                try:
                    parsed = float(value)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(parsed) and parsed > 0 and str(model).strip():
                    bucket[str(model).strip().casefold()] = parsed
            continue
        # A flat {"model-name": weight} form is useful when one vendor is in
        # the profile; it applies to every vendor and remains read-compatible.
        try:
            parsed = float(models)
        except (TypeError, ValueError):
            continue
        if math.isfinite(parsed) and parsed > 0 and str(vendor).strip():
            target.setdefault("*", {})[str(vendor).strip().casefold()] = parsed


ACCOUNT_CAPS: dict[str, dict[str, int]] = {}
_merge_account_caps(ACCOUNT_CAPS, LOCAL_OVERRIDES.get("account_caps"))

MODEL_WEIGHTS: dict[str, dict[str, float]] = {}
_merge_model_weights(
    MODEL_WEIGHTS,
    LOCAL_OVERRIDES.get("model_weights", LOCAL_OVERRIDES.get("model_weights_by_vendor")),
)


def account_cap(
    vendor: str,
    account: str | None = None,
    *,
    default: int | None = None,
    configured_caps: dict[str, dict[str, int]] | None = None,
) -> int:
    """Return the cap for one vendor/account, with a vendor fallback."""
    vendor_key = _canonical_pool(vendor)
    configured = (configured_caps if configured_caps is not None else ACCOUNT_CAPS).get(
        vendor_key, {}
    )
    if vendor_key == "grok" and account not in {None, "", "default", "host"}:
        identity = account_identity("grok", account=account)
        if identity is not None:
            matches = [
                int(value)
                for name, value in configured.items()
                if name != "default"
                and account_identity("grok", account=name) == identity
            ]
            if matches:
                return min(matches)
    account_key = canonical_account_identity(vendor_key, account or "default")
    value = configured.get(account_key, configured.get("default"))
    if value is not None:
        return int(value)
    if default is not None:
        return int(default)
    return int(
        DEFAULT_ACCOUNT_CAPS.get(
            vendor_key,
            DEFAULT_AGENT_CAPS.get(vendor_key, DEFAULT_AGENT_CAPS.get(vendor, 2)),
        )
    )


def model_weight(vendor: str, model: str | None = None) -> float:
    """Return configured slot weight for a model; unconfigured models weigh 1."""
    model_key = str(model or "").strip().casefold()
    if not model_key:
        return 1.0
    vendor_key = _canonical_pool(vendor)
    value = MODEL_WEIGHTS.get(vendor_key, {}).get(model_key)
    if value is None:
        value = MODEL_WEIGHTS.get("*", {}).get(model_key)
    if value is None:
        return 1.0
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return 1.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 1.0


def _positive_int_or(value: object, default):
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed > 0 else default


def local_hard_cap(default: int) -> int:
    """Conf ``hard_cap`` if set to a positive int, else ``default``."""
    return _positive_int_or(LOCAL_OVERRIDES.get("hard_cap"), default)


def local_operating_total() -> int | None:
    """Conf ``operating_total`` (or ``max_total``) as a positive int, else None."""
    value = LOCAL_OVERRIDES.get("operating_total", LOCAL_OVERRIDES.get("max_total"))
    return _positive_int_or(value, None)


def local_worker_rss_ceiling_mb() -> int | None:
    """Configured per-worker RSS ceiling in MB, or None when unset."""
    return _positive_int_or(LOCAL_OVERRIDES.get("worker_rss_ceiling_mb"), None)


# --- capacity profile seeding -------------------------------------------------
# A fresh machine had no capacity profile at all: nothing in the installer, init,
# or doctor created ~/.goal-flight/capacity.local.json, so every new install ran
# on the committed generic baseline while the tuned values lived only in one
# operator's hand-written file. Seeding gives every install a profile with real
# provenance.

CAPACITY_RESERVE_MB = 3072          # leave this much for the OS and the controller
CAPACITY_MB_PER_AGENT = 400         # fleet-average worker RSS; the acquire-time
                                    # RSS budget and worst_worker_mb still clamp
                                    # real concurrency, so this sizes the CEILING
                                    # input, not the achievable parallelism.


def _system_memory_mb() -> int | None:
    """Physical RAM in MB, or None when it cannot be determined."""
    try:
        import subprocess

        out = subprocess.run(
            ["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=5
        )
        if out.returncode == 0 and out.stdout.strip().isdigit():
            return int(out.stdout.strip()) // (1024 * 1024)
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if pages > 0 and page_size > 0:
            return (pages * page_size) // (1024 * 1024)
    except (ValueError, OSError, AttributeError):
        pass
    return None


def recommended_hard_cap(default: int = 40) -> int:
    """Machine ceiling from RAM: (total - reserve) / per-agent.

    Returns ``default`` when memory cannot be read, so an unknown machine gets
    the conservative committed baseline rather than a guess.
    """
    total_mb = _system_memory_mb()
    if not total_mb or total_mb <= CAPACITY_RESERVE_MB:
        return default
    return max(1, (total_mb - CAPACITY_RESERVE_MB) // CAPACITY_MB_PER_AGENT)


def seed_capacity_conf(path: Path | None = None, *, force: bool = False) -> dict:
    """Write a starter capacity profile when none exists.

    Never overwrites an existing profile without ``force``: the file is the
    operator's tuning record, and clobbering it would discard measurements the
    committed defaults cannot reproduce.
    """
    target = Path(path) if path is not None else _local_conf_path()
    if target.exists() and not force:
        return {"status": "exists", "path": str(target)}
    cap = recommended_hard_cap()
    profile = {
        "_comment": (
            "Machine-local goal-flight capacity tuning. Gitignored by location. "
            "hard_cap seeded from (system memory - "
            f"{CAPACITY_RESERVE_MB}MB reserve) / {CAPACITY_MB_PER_AGENT}MB per agent; "
            "the acquire-time RSS budget and worst_worker_mb still bound real "
            "concurrency. agent_caps are measured provider tolerances. Record a "
            "reason and a date when you change a value."
        ),
        "hard_cap": cap,
        "operating_total": cap,
        "agent_caps": dict(COMMITTED_AGENT_CAPS),
        "account_caps": {},
        "account_project_allowlist": {},
        "model_weights": {},
        "refused_models": {},
        "agent_model_allow": {},
    }
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(profile, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except OSError as exc:
        return {"status": "error", "path": str(target), "error": str(exc)}
    return {"status": "created", "path": str(target), "hard_cap": cap}
