#!/usr/bin/env python3
"""Render provider headroom from optional local usage readers."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Sequence

import goalflight_dispatch_states
import goalflight_ledger
import goalflight_rate_pressure
import goalflight_traffic


DEFAULT_TIMEOUT_S = 20.0
# --deep opens a real TUI per Claude account. A measured three-account sweep runs
# ~120s, but per-capture time is highly variable and a capture can overrun its
# own nominal cap, so a budget sized to the typical case turns a slow run into a
# fake failure. This bound exists only to stop a genuine hang, not to pace the
# work - size it far above the observed worst case.
DEEP_TIMEOUT_S = 900.0
PACKAGE_READERS_DIR = Path(__file__).resolve().parent
DEFAULT_READERS_DIR = PACKAGE_READERS_DIR / "ext"


@dataclass(frozen=True)
class ReaderSpec:
    key: str
    provider: str
    filename: str
    # extra_args: the claude sweep defaults to full TUI captures, which exceed the
    # aggregator's per-reader timeout; the table only needs the fast login-health
    # pass (run the reader directly for full numbers).
    extra_args: tuple = ()
    # deep_args: what --deep passes instead, for readers whose headroom and reset
    # numbers are only reachable through a slow capture. None keeps extra_args.
    deep_args: tuple | None = None

    def args_for(self, deep: bool) -> tuple:
        if deep and self.deep_args is not None:
            return self.deep_args
        return self.extra_args


READERS = (
    ReaderSpec("codex", "codex", "codex_usage.py"),
    ReaderSpec("grok", "grok", "grok_usage.py"),
    ReaderSpec("muse", "muse", "muse_usage.py"),
    # The ext-zone reader (scripts/ext/kimi_usage.py) and its payload contract
    # (source "kimi_code_usages", label "kimi-code") are not ours to rename; the
    # dispatch handle is "moonshot", so the DISPLAY label maps at this boundary.
    ReaderSpec("kimi", "moonshot", "kimi_usage.py"),
    ReaderSpec("cursor", "cursor", "cursor_usage.py"),
    # QUARANTINED: no deep variant. Letting the claude reader run its full TUI
    # capture is not merely slow, it is unsafe - the capture does not reliably
    # isolate per account. Observed 2026-07-27: a sweep left the 'work' label
    # resolving to the live account instead of its own, and the sweep's
    # sync-back then propagates that into the label's stored backup, so one
    # account's credential silently replaces another's. It also never yields the
    # reset text it exists to collect (percentages parse, reset lines do not).
    # Restore deep_args=() only once per-account isolation is proven.
    ReaderSpec("claude", "claude", "claude_usage.py", ("--skip-tui",)),
)

ROW_KEYS = ("provider", "account", "remaining", "used", "reset_at", "flags")
REPORT_ROW_KEYS = ROW_KEYS + ("evidence",)
AUTH_MARKERS = (
    "auth",
    "credential",
    "login",
    "token",
    "http 401",
    "http 403",
)
FLAG_TEXT = {
    "walled": "⛔wall",
    "auth-broken": "⚠auth",
    "unavailable": "⚠unavailable",
    "timeout": "⚠timeout",
}

# Three-state headroom. The fresher measurable source wins; an unmeasurable
# probe is UNKNOWN even when a dispatch exhaustion record exists.
HEADROOM_HEALTHY = "healthy"
HEADROOM_EXHAUSTED = "exhausted"
HEADROOM_UNKNOWN = "unknown"
SOURCE_PROBE = "quota_probe"
SOURCE_DISPATCH = "dispatch"

_PROBE_HEADROOM = {
    "reported": HEADROOM_HEALTHY,
    "walled": HEADROOM_EXHAUSTED,
}
_DISPATCH_HEADROOM = {
    "served": HEADROOM_HEALTHY,
    goalflight_dispatch_states.QUOTA_EXHAUSTED_STATE: HEADROOM_EXHAUSTED,
}


def _number(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        parsed = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("%"):
            text = text[:-1].strip()
        try:
            parsed = float(text)
        except ValueError:
            return None
    else:
        return None
    return parsed if math.isfinite(parsed) else None


def _format_number(value: float) -> str:
    if value.is_integer():
        return str(int(value))
    return f"{value:.1f}".rstrip("0").rstrip(".")


def _label(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = " ".join(value.split())
    return cleaned[:80] or None


def parse_reset(value: object) -> float | None:
    """Normalize epoch seconds or an ISO timestamp to epoch seconds."""
    numeric = _number(value)
    if numeric is not None:
        if abs(numeric) >= 100_000_000_000:
            numeric /= 1000
        return numeric
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.astimezone()
        return parsed.timestamp()
    except (OverflowError, ValueError):
        return None


def _reset_candidates(mapping: Mapping[str, Any] | None) -> list[float]:
    if not isinstance(mapping, Mapping):
        return []
    values = []
    for key in (
        "reset_at",
        "resets_at",
        "resetTime",
        "reset_time",
        "session_reset_at",
        "weekly_reset_at",
        "weekly_sonnet_reset_at",
    ):
        parsed = parse_reset(mapping.get(key))
        if parsed is not None:
            values.append(parsed)
    return values


def _window_reset(usage: Mapping[str, Any]) -> float | None:
    windows = usage.get("windows")
    if not isinstance(windows, list):
        return None
    candidates = [
        parsed
        for window in windows
        if isinstance(window, Mapping)
        for parsed in _reset_candidates(window)
    ]
    return min(candidates) if candidates else None


_WINDOW_UNIT_SECONDS = {
    "SECOND": 1.0,
    "SECONDS": 1.0,
    "SEC": 1.0,
    "MINUTE": 60.0,
    "MINUTES": 60.0,
    "MIN": 60.0,
    "HOUR": 3600.0,
    "HOURS": 3600.0,
    "HR": 3600.0,
    "DAY": 86400.0,
    "DAYS": 86400.0,
}


def _window_span_seconds(window: Mapping[str, Any]) -> float | None:
    duration = _number(window.get("duration"))
    if duration is None or duration <= 0:
        return None
    raw_unit = window.get("timeUnit") or window.get("time_unit")
    if not isinstance(raw_unit, str):
        return None
    unit = raw_unit.strip().upper()
    if unit.startswith("TIME_UNIT_"):
        unit = unit[len("TIME_UNIT_") :]
    multiplier = _WINDOW_UNIT_SECONDS.get(unit)
    if multiplier is None:
        return None
    return duration * multiplier


def _format_window_span(seconds: float) -> str:
    if seconds < 90 * 60:
        return f"{_format_number(seconds / 60)}m"
    hours = seconds / 3600
    if hours < 48:
        return f"{_format_number(hours)}h"
    return f"{_format_number(hours / 24)}d"


def _local_hhmm(reset_at: float) -> str:
    try:
        return datetime.fromtimestamp(reset_at).astimezone().strftime("%H:%M")
    except (OSError, OverflowError, ValueError):
        return "—"


def _constraint_from_mapping(
    mapping: Mapping[str, Any], *, is_window: bool
) -> dict[str, Any]:
    return {
        "remaining": _number(mapping.get("remaining")),
        "limit": _number(mapping.get("limit")),
        "remaining_percent": _number(mapping.get("remaining_percent")),
        "used_percent": _number(mapping.get("used_percent")),
        "unit": _label(mapping.get("unit")),
        "resets": _reset_candidates(mapping),
        "is_window": is_window,
        "window_seconds": _window_span_seconds(mapping) if is_window else None,
    }


def _constraint_tightness(constraint: Mapping[str, Any]) -> float | None:
    remaining = _number(constraint.get("remaining"))
    limit = _number(constraint.get("limit"))
    remaining_percent = _number(constraint.get("remaining_percent"))
    used_percent = _number(constraint.get("used_percent"))
    if remaining is not None and limit is not None and limit > 0:
        return remaining / limit
    if remaining_percent is not None:
        return remaining_percent / 100.0
    if used_percent is not None:
        return _percent_remaining(used_percent) / 100.0
    if remaining is not None:
        return remaining
    return None


def _pick_binding(usage: Mapping[str, Any]) -> dict[str, Any]:
    """The tightest of the cycle budget and every rate window.

    A spent window with leftover cycle budget is still a wall. Displaying the
    cycle number is the dangerous direction: it looks like headroom exists.
    """
    cycle = _constraint_from_mapping(usage, is_window=False)
    candidates = [cycle]
    windows = usage.get("windows")
    if isinstance(windows, list):
        for window in windows:
            if isinstance(window, Mapping):
                candidates.append(_constraint_from_mapping(window, is_window=True))
    scored: list[tuple[float, float, dict[str, Any]]] = []
    for constraint in candidates:
        tightness = _constraint_tightness(constraint)
        if tightness is None:
            continue
        resets = constraint.get("resets") or []
        reset_at = min(resets) if resets else float("inf")
        scored.append((tightness, reset_at, constraint))
    if not scored:
        return cycle
    scored.sort(key=lambda item: (item[0], item[1]))
    return scored[0][2]


def _usage_binding_reset(usage: Mapping[str, Any]) -> float | None:
    windows = usage.get("windows")
    if isinstance(windows, list) and windows:
        resets = _pick_binding(usage).get("resets") or []
        if resets:
            return min(resets)
    resets = _reset_candidates(usage)
    if resets:
        return min(resets)
    return _window_reset(usage)


def _fields_remaining(
    constraint: Mapping[str, Any],
) -> tuple[str | None, float | None, float | None]:
    remaining = _number(constraint.get("remaining"))
    limit = _number(constraint.get("limit"))
    remaining_percent = _number(constraint.get("remaining_percent"))
    used_percent = _number(constraint.get("used_percent"))
    unit = constraint.get("unit")
    if not isinstance(unit, str):
        unit = None

    if remaining is not None and limit is not None:
        if used_percent is None and limit > 0:
            # A count-based reader ("92 of 100 left") pins the consumed share
            # just as firmly as one that reports a percentage, so the operator-
            # facing USED column should not go blank for it.
            #   used% = 100 * (limit - remaining) / limit
            #         = 100 * (100 - 92) / 100 = 8%
            # Units: (count - count) / count is dimensionless; *100 is percent.
            # Limiting cases: remaining == limit -> 0% used; remaining == 0 ->
            # 100% used. limit <= 0 is degenerate (nothing to be a share OF), so
            # it stays None and the column renders blank rather than dividing.
            used_percent = 100.0 * (limit - remaining) / limit
        return (
            f"{_format_number(remaining)}/{_format_number(limit)}",
            remaining,
            used_percent,
        )
    if remaining_percent is not None:
        return f"{_format_number(remaining_percent)}%", remaining_percent, used_percent
    if used_percent is not None:
        computed = _percent_remaining(used_percent)
        return f"{_format_number(computed)}%", computed, used_percent
    if remaining is not None and unit:
        return f"{_format_number(remaining)} {unit}", remaining, used_percent
    if remaining is not None:
        return _format_number(remaining), remaining, used_percent
    return None, None, used_percent


def _with_window_annotation(text: str, binding: Mapping[str, Any]) -> str:
    seconds = binding.get("window_seconds")
    if isinstance(seconds, (int, float)) and seconds > 0:
        label = f"{_format_window_span(float(seconds))} window"
    else:
        label = "window"
    resets = binding.get("resets") or []
    if resets:
        label = f"{label}, resets {_local_hhmm(min(resets))}"
    return f"{text} ({label})"


def _row(
    provider: str,
    *,
    account: str | None,
    remaining: str,
    reset_at: float | None,
    flags: Sequence[str] = (),
    used: str | None = None,
) -> dict[str, object]:
    # `used` is the operator-facing reading (consumed), matching what vendor
    # consoles show. `remaining` stays in the payload unchanged so --json
    # consumers and the internal binding-constraint ranking are untouched --
    # only the rendered column flips. Rows with no numeric reading ("ok",
    # "lapsed", "Ultra · quota UI-only") pass used=None and render as-is.
    return {
        "provider": provider,
        "account": account,
        "remaining": remaining,
        "used": used,
        "reset_at": reset_at,
        "flags": list(dict.fromkeys(flags)),
    }


def unavailable_row(provider: str) -> dict[str, object]:
    return _row(
        provider,
        account=None,
        remaining="unavailable",
        reset_at=None,
        flags=("unavailable",),
    )


def timed_out_row(provider: str) -> dict[str, object]:
    """A reader that ran out of budget measured nothing - it did not measure bad.

    Rendering that as "unavailable" is the same mistake as reporting a missing
    binary as a version mismatch: it points the reader at the account when the
    fault is in the harness, and the account then gets debugged for hours.
    """
    return _row(
        provider,
        account=None,
        remaining="timed out",
        reset_at=None,
        flags=("timeout",),
    )


def _failed_record(record: Mapping[str, Any]) -> tuple[str, str] | None:
    if record.get("ok") is not False:
        return None
    error = record.get("error")
    lowered = error.lower() if isinstance(error, str) else ""
    # A lapsed token with a live refresh grant auto-heals on the provider
    # CLI's next use — real headroom state unknown, but no human login needed.
    if lowered.startswith("token_lapsed"):
        return "lapsed (auto-heals)", ""
    if any(marker in lowered for marker in AUTH_MARKERS):
        return "needs-login", "auth-broken"
    return "unavailable", "unavailable"


def _percent_remaining(used_percent: float) -> float:
    return min(100.0, max(0.0, 100.0 - used_percent))


def _used_text(used: float | None) -> str | None:
    if used is None:
        return None
    return f"{_format_number(min(100.0, max(0.0, used)))}%"


def _usage_remaining(
    usage: object,
    *,
    render: str = "remaining",
) -> tuple[str | None, float | None, float | None]:
    """Return display text, numeric remaining, and numeric used percent.

    When ``usage.windows`` is present, the displayed reading is the binding
    constraint — the tightest remaining/limit ratio across the cycle budget
    and every rate window. Engines that report no windows keep the
    cycle-only reading unchanged.

    ``render="used"`` returns the consumed-side text for the SAME binding
    constraint, carrying the same window annotation. The numeric elements are
    identical either way, so a caller that needs both columns asks twice rather
    than duplicating the binding pick and drifting from it.
    """
    if isinstance(usage, str):
        return (None if render == "used" else _label(usage)), None, None
    if not isinstance(usage, Mapping):
        return None, None, None

    windows = usage.get("windows")
    if isinstance(windows, list) and windows:
        binding = _pick_binding(usage)
        text, remaining_value, used = _fields_remaining(binding)
        if render == "used":
            text = _used_text(used)
        if text and binding.get("is_window"):
            text = _with_window_annotation(text, binding)
        return text, remaining_value, used

    text, remaining_value, used = _fields_remaining(
        _constraint_from_mapping(usage, is_window=False)
    )
    if render == "used":
        text = _used_text(used)
    return text, remaining_value, used


def _window_remaining_percent(window: Mapping[str, Any]) -> float | None:
    remaining_percent = _number(window.get("remaining_percent"))
    if remaining_percent is not None:
        return min(100.0, max(0.0, remaining_percent))
    used_percent = _number(window.get("used_percent"))
    if used_percent is None:
        used_text = window.get("used")
        if isinstance(used_text, str) and used_text.strip().endswith("%"):
            used_percent = _number(used_text)
    if used_percent is not None:
        return _percent_remaining(used_percent)

    remaining = _number(window.get("remaining"))
    if remaining is None:
        return None
    limit = _number(window.get("limit"))
    if limit is not None and limit > 0:
        return min(100.0, max(0.0, 100.0 * remaining / limit))
    raw_remaining = window.get("remaining")
    if isinstance(raw_remaining, str) and "/" in raw_remaining:
        left, _, right = raw_remaining.partition("/")
        numerator, denominator = _number(left), _number(right)
        if numerator is not None and denominator is not None and denominator > 0:
            return min(100.0, max(0.0, 100.0 * numerator / denominator))
    if isinstance(raw_remaining, str) and " " in raw_remaining:
        remaining = _number(raw_remaining.split(maxsplit=1)[0])
    if isinstance(raw_remaining, str) and raw_remaining.strip().endswith("%"):
        return min(100.0, max(0.0, remaining))
    if 0.0 <= remaining <= 100.0:
        return remaining
    return None


def _quota_window_mappings(row: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    mappings: list[Mapping[str, Any]] = [row]
    sources = [row]
    usage = row.get("usage")
    if isinstance(usage, Mapping):
        sources.append(usage)
        mappings.append(usage)
    for source in tuple(sources):
        for key in ("primary", "secondary", "weekly"):
            nested = source.get(key)
            if isinstance(nested, Mapping):
                sources.append(nested)
                mappings.append(nested)

    for source in sources:
        windows = source.get("windows")
        if isinstance(windows, list):
            mappings.extend(
                window for window in windows if isinstance(window, Mapping)
            )
        for prefix in ("primary", "secondary", "weekly"):
            window = {
                target: source[source_key]
                for target, source_key in (
                    ("remaining_percent", f"{prefix}_remaining_percent"),
                    ("used_percent", f"{prefix}_used_percent"),
                    ("remaining", f"{prefix}_remaining"),
                    ("used", f"{prefix}_used"),
                    ("reset_at", f"{prefix}_reset_at"),
                )
                if source_key in source
            }
            if window:
                mappings.append(window)
    return mappings


def _binding_quota_window(
    row: Mapping[str, Any],
) -> tuple[float | None, float | None]:
    """Return the least remaining reported window and its reset time."""
    candidates = []
    for window in _quota_window_mappings(row):
        remaining = _window_remaining_percent(window)
        if remaining is None:
            continue
        resets = _reset_candidates(window)
        reset_at = min(resets) if resets else None
        candidates.append((remaining, reset_at))
    if not candidates:
        return None, None
    return min(
        candidates,
        key=lambda item: (
            item[0],
            item[1] if item[1] is not None else float("inf"),
        ),
    )


def worker_burn_pct_per_day(engine: str) -> float:
    """Read the shared worker burn rate, with measured per-engine defaults."""
    if engine == "grok":
        return 0.0
    default = 4.0 if engine == "codex" else 0.0
    configured_path = os.environ.get("GOALFLIGHT_ROUTING_STATE", "").strip()
    path = (
        Path(configured_path).expanduser()
        if configured_path
        else Path.home() / ".goal-flight" / "routing-state.json"
    )
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    if not isinstance(state, Mapping) or "worker_burn_pct_per_day" not in state:
        return default

    configured = _number(state.get("worker_burn_pct_per_day"))
    if configured is None or configured < 0:
        if engine == "codex":
            print(
                "goalflight_usage: configured worker_burn_pct_per_day is invalid; "
                "using 4.0 %/day for codex",
                file=sys.stderr,
            )
        return default
    return configured


def rank_accounts_by_reset_need(
    rows: Sequence[Mapping[str, Any]],
    live_counts: Mapping[str, object] | None,
    now: float,
    b: float | None,
) -> list[str]:
    """Rank accounts by remaining binding-window need, highest first."""
    burn_rate = _number(b)
    if burn_rate is None or burn_rate < 0:
        burn_rate = 0.0
    current = _number(now)
    if current is None:
        current = time.time()

    account_windows: dict[str, tuple[float, float | None]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if "account" in row:
            raw_account = row.get("account")
        elif "seat" in row:
            raw_account = row.get("seat")
        else:
            continue
        account = "" if raw_account is None else str(raw_account).strip()
        remaining, reset_at = _binding_quota_window(row)
        if remaining is None:
            continue
        previous = account_windows.get(account)
        if previous is None or (
            remaining,
            reset_at if reset_at is not None else float("inf"),
        ) < (
            previous[0],
            previous[1] if previous[1] is not None else float("inf"),
        ):
            account_windows[account] = (remaining, reset_at)

    # Premise: quota not spent by reset is lost. If R is remaining quota and D
    # is days to reset, plain need is R/D (%/day): 11% in 0.01 d is 1100 %/day,
    # ahead of 18% in 1.5 d at 12 %/day. With n live workers burning b %/day
    # each, n*b*D percentage points are expected to be spent before reset;
    # spread over D days, load-aware need is R/D - n*b (%/day). A new worker
    # subtracts b, so re-ranking water-fills similar accounts. For example,
    # A at 11% in 0.01 d with n=5,b=40 has 900 %/day; B at 12% in 0.01 d
    # with n=0 has 1200 %/day and ranks first. Unknown resets follow measured
    # resets and fall back to remaining percent. The 4 %/day Codex default
    # comes from 70-minute usage deltas on 2026-11-24: 000004 rose 84->88%
    # across ~22 live workers (0.0026 %/worker-minute * 1440 = 3.7 %/day),
    # 000003 measured 3.7 %/day, and 000005 measured 2.6 %/day; integer
    # percentage readings support rounding the default to 4 %/day.
    ranked = []
    for account, (remaining, reset_at) in account_windows.items():
        if reset_at is None or reset_at <= current:
            ranked.append((1, -remaining, account))
            continue
        days_to_reset = (reset_at - current) / 86400.0
        live = _number((live_counts or {}).get(account)) or 0.0
        need = remaining / days_to_reset - live * burn_rate
        ranked.append((0, -need, account))
    ranked.sort()
    return [account for _, _, account in ranked]


def _apply_reported_headroom(
    row: dict[str, object], record: Mapping[str, Any]
) -> None:
    """Apply optional cross-provider headroom fields to a normalized row."""
    details = []
    if "prepaid_balance" in record:
        prepaid_balance = _number(record.get("prepaid_balance"))
        if prepaid_balance is not None and prepaid_balance > 0:
            flags = row.get("flags")
            if isinstance(flags, list):
                row["flags"] = [flag for flag in flags if flag != "walled"]
        details.append(
            "prepaid="
            + (
                "unknown"
                if prepaid_balance is None
                else _format_number(prepaid_balance)
            )
        )

    # `product_usage` is deliberately NOT rendered. Its percentages are shares of
    # one already-spent budget and sum to 100 (measured 2026-08-11: GrokBuild 95,
    # GrokVoice 3, GrokChat 2) -- a receipt for where consumed credit went, not
    # per-product headroom. Printing it beside a remaining-percent column invites
    # exactly the wrong reading: "GrokBuild 95%" next to "0%" looks like one lane
    # is nearly spent while others are free, when in truth there is one budget and
    # it is gone. It answers no dispatch question, so it stays out of the row; the
    # reader still carries it for anyone querying --json deliberately.

    if details:
        remaining = str(row.get("remaining") or "unknown")
        row["remaining"] = " · ".join((remaining, *details))
        # The rendered column reads `used`, so the same detail suffix has to be
        # composed onto it too. Composing only onto `remaining` silently dropped
        # `prepaid=` and the session/week breakdown from the table.
        if row.get("used"):
            row["used"] = " · ".join((str(row["used"]), *details))


def _normalize_codex(record: Mapping[str, Any], now: float) -> dict[str, object]:
    del now
    account = _label(record.get("seat"))
    usage = record.get("usage")
    usage_mapping = usage if isinstance(usage, Mapping) else record
    binding_remaining, binding_reset_at = _binding_quota_window(record)
    reset_at = (
        binding_reset_at
        if binding_remaining is not None
        else _usage_binding_reset(usage_mapping) or parse_reset(record.get("reset_at"))
    )
    failure = _failed_record(record)
    if failure is not None:
        remaining, flag = failure
        row = _row(
            "codex",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,),
        )
        _preserve_codex_weekly_fields(row, record)
        return row

    remaining, remaining_value, used = _usage_remaining(usage_mapping)
    if binding_remaining is not None and (
        remaining_value is None or not math.isclose(remaining_value, binding_remaining)
    ):
        remaining_value = binding_remaining
        used = 100.0 - binding_remaining
        remaining = f"{_format_number(binding_remaining)}%"
    elif remaining_value is None and usage_mapping is not record:
        used = _number(record.get("used_percent"))
        if used is not None:
            remaining_value = _percent_remaining(used)
            remaining = f"{_format_number(remaining_value)}%"
    if remaining_value is None or remaining is None:
        row = _row(
            "codex",
            account=account,
            remaining="unknown",
            reset_at=reset_at,
        )
        _preserve_codex_weekly_fields(row, record)
        return row
    flags = (
        ("walled",)
        if (used is not None and used >= 100) or remaining_value <= 0
        else ()
    )
    row = _row(
        "codex",
        account=account,
        remaining=remaining,
        used=_used_text(used),
        reset_at=reset_at,
        flags=flags,
    )
    _preserve_codex_weekly_fields(row, record)
    return row


def _preserve_codex_weekly_fields(
    row: dict[str, object], record: Mapping[str, Any]
) -> None:
    """Carry optional weekly quota evidence through the normalized row."""
    usage_mapping = record.get("usage")
    sources = [record]
    if isinstance(usage_mapping, Mapping):
        sources.append(usage_mapping)
    weekly_mapping = record.get("weekly")
    if isinstance(weekly_mapping, Mapping):
        sources.append(weekly_mapping)
    weekly: dict[str, object] = {}
    for normalized_key in (
        "weekly_used_percent",
        "weekly_remaining_percent",
    ):
        for source in sources:
            if normalized_key in source:
                weekly[normalized_key] = source[normalized_key]
                break
        if normalized_key not in weekly and isinstance(weekly_mapping, Mapping):
            short_key = normalized_key.removeprefix("weekly_")
            if short_key in weekly_mapping:
                weekly[normalized_key] = weekly_mapping[short_key]
    if weekly:
        row.update(weekly)


_STALE_HOST_TOKEN_NOTE = "stale host token"


def _grok_identity(record: Mapping[str, Any]) -> str | None:
    raw = record.get("identity")
    if not isinstance(raw, str):
        return None
    identity = raw.strip()
    return identity or None


def _fold_stale_grok_host(records: Sequence[object]) -> list[object]:
    """Drop a host login when a named account of the same identity is ok.

    Keep the named account's headroom whether the host probe succeeded or
    failed. Only an auth-broken host warrants a stale-token note. Folding
    happens here, not in the reader, so grok_usage.py --json stays one record
    per login.
    """
    healthy_named: set[str] = set()
    for record in records:
        if not isinstance(record, Mapping):
            continue
        identity = _grok_identity(record)
        if identity and record.get("account") and record.get("ok") is True:
            healthy_named.add(identity)

    stale_identities: set[str] = set()
    kept: list[object] = []
    for record in records:
        if not isinstance(record, Mapping):
            kept.append(record)
            continue
        identity = _grok_identity(record)
        is_host = not record.get("account")
        if is_host and identity and identity in healthy_named:
            failure = _failed_record(record)
            if failure is not None and failure[1] == "auth-broken":
                stale_identities.add(identity)
            continue
        kept.append(record)

    if not stale_identities:
        return kept

    annotated: list[object] = []
    for record in kept:
        if (
            isinstance(record, Mapping)
            and record.get("account")
            and record.get("ok") is True
            and _grok_identity(record) in stale_identities
        ):
            copy = dict(record)
            copy["stale_host_token"] = True
            annotated.append(copy)
        else:
            annotated.append(record)
    return annotated


def _note_stale_host_token(row: dict[str, object]) -> None:
    remaining = str(row.get("remaining") or "unknown")
    row["remaining"] = f"{remaining} · {_STALE_HOST_TOKEN_NOTE}"
    used = row.get("used")
    if used:
        row["used"] = f"{used} · {_STALE_HOST_TOKEN_NOTE}"


def _normalize_grok(record: Mapping[str, Any], now: float) -> dict[str, object]:
    """One subscription credit pool, shaped like a codex seat window.

    A reader failure keeps its reason rather than resolving to a percentage:
    the backing endpoint is undocumented, so a contract change must read as
    "could not measure", never as full headroom.
    """
    del now
    reset_at = parse_reset(record.get("reset_at"))
    # None = the host ~/.grok login, which renders as a bare "grok" row.
    account = record.get("account") or None
    failure = _failed_record(record)
    if failure is not None:
        remaining, flag = failure
        return _row(
            "grok",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,) if flag else (),
        )

    used = _number(record.get("used_percent"))
    if used is None:
        return _row("grok", account=account, remaining="unknown", reset_at=reset_at)
    remaining_value = _percent_remaining(used)
    flags = ("walled",) if used >= 100 or remaining_value <= 0 else ()
    return _row(
        "grok",
        account=account,
        remaining=f"{_format_number(remaining_value)}%",
        used=f"{_format_number(min(100.0, max(0.0, used)))}%",
        reset_at=reset_at,
        flags=flags,
    )


def _normalize_muse(record: Mapping[str, Any], now: float) -> dict[str, object]:
    del now
    if record.get("ok") is False or record.get("error"):
        return unavailable_row("muse")
    usage = record.get("usage", record)
    usage_mapping = usage if isinstance(usage, Mapping) else None
    if usage_mapping is None:
        return unavailable_row("muse")
    if (
        usage_mapping.get("reason") == "no_allowance"
        and usage_mapping.get("allowance", object()) is None
    ):
        return _row(
            "muse",
            account=None,
            remaining="no metered allowance",
            used=None,
            reset_at=None,
            flags=(),
        )
    remaining, remaining_value, used = _usage_remaining(usage_mapping)
    used_text, _, _ = _usage_remaining(usage_mapping, render="used")
    resets = _reset_candidates(usage_mapping)
    reset_at = min(resets) if resets else None
    flags = (
        ("walled",)
        if (remaining_value is not None and remaining_value <= 0)
        or (used is not None and used >= 100)
        else ()
    )
    return _row(
        "muse",
        account=None,
        remaining=remaining or "unknown",
        used=used_text,
        reset_at=reset_at,
        flags=flags,
    )


def _normalize_kimi(record: Mapping[str, Any], now: float) -> dict[str, object]:
    del now
    source = record.get("source")
    label = _label(record.get("label"))
    account = None
    if label not in (None, "kimi", "kimi-code") or source != "kimi_code_usages":
        account = label

    usage = record.get("usage")
    usage_mapping = usage if isinstance(usage, Mapping) else None
    reset_at = (
        _usage_binding_reset(usage_mapping) if usage_mapping is not None else None
    )
    if reset_at is None:
        resets = _reset_candidates(record)
        reset_at = min(resets) if resets else None

    failure = _failed_record(record)
    if failure is not None:
        remaining, flag = failure
        return _row(
            "moonshot",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,),
        )

    remaining, remaining_value, used = _usage_remaining(usage)
    # This reader speaks in counts, so the consumed share is derived rather
    # than reported; ask for the same binding constraint rendered used-side so
    # the column matches codex and grok instead of showing what is LEFT.
    used_text, _, _ = _usage_remaining(usage, render="used")
    flags = ()
    if (remaining_value is not None and remaining_value <= 0) or (
        used is not None and used >= 100
    ):
        flags = ("walled",)
    return _row(
        "moonshot",
        account=account,
        remaining=remaining or "unknown",
        used=used_text,
        reset_at=reset_at,
        flags=flags,
    )


def _normalize_cursor(record: Mapping[str, Any], now: float) -> dict[str, object]:
    del now
    label = _label(record.get("label"))
    account = label if label not in (None, "cursor") else None
    usage = record.get("usage")
    usage_mapping = usage if isinstance(usage, Mapping) else None
    resets = _reset_candidates(usage_mapping) + _reset_candidates(record)
    reset_at = min(resets) if resets else None

    failure = _failed_record(record)
    if failure is not None:
        remaining, flag = failure
        return _row(
            "cursor",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,),
        )

    remaining, remaining_value, used = _usage_remaining(usage)
    if remaining is None:
        remaining = _label(record.get("note")) or "unknown"
    flags = ()
    if (remaining_value is not None and remaining_value <= 0) or (
        used is not None and used >= 100
    ):
        flags = ("walled",)
    return _row(
        "cursor",
        account=account,
        remaining=remaining,
        reset_at=reset_at,
        flags=flags,
    )


def _first_numeric(*values: object) -> float | None:
    for value in values:
        parsed = _number(value)
        if parsed is not None:
            return parsed
    return None


# The claude reader emits one record per saved account label, each carrying its
# own "login_status": "ok", "pending" (saved but not materialized yet),
# "expired"/"logged out", "error (<stage>)", or "unknown".  Every record becomes
# its own table row so a healthy label is never masked by a stale sibling.
CLAUDE_LOGGED_OUT_STATES = ("expired", "logged out", "logged-out")
CLAUDE_PENDING_STATES = ("pending",)


def _claude_login_status(record: Mapping[str, Any]) -> str:
    status = _label(record.get("login_status"))
    return status.lower() if status else ""


def _normalize_claude(record: Mapping[str, Any], now: float) -> dict[str, object]:
    account = _label(record.get("label"))
    status = _claude_login_status(record)
    usage = record.get("usage")
    usage_mapping = usage if isinstance(usage, Mapping) else {}
    resets = _reset_candidates(record) + _reset_candidates(usage_mapping)
    reset_at = min(resets) if resets else None
    cooldown_s = _number(record.get("cooldown_s"))
    if reset_at is None and cooldown_s is not None and cooldown_s > 0:
        reset_at = now + cooldown_s

    if record.get("logged_in") is False or status in CLAUDE_LOGGED_OUT_STATES:
        return _row(
            "claude",
            account=account,
            remaining="needs-login",
            reset_at=reset_at,
            flags=("auth-broken",),
        )
    # Pending is a saved label whose credentials have not been materialized yet:
    # honestly distinct from "unknown" (indeterminate) and "unavailable" (the
    # reader itself failed), so it is reported before any error treatment.
    if status in CLAUDE_PENDING_STATES:
        return _row(
            "claude",
            account=account,
            remaining="pending",
            reset_at=reset_at,
        )
    if status.startswith("error") or (
        record.get("logged_in") is None and record.get("error")
    ):
        failure = _failed_record({**record, "ok": False})
        assert failure is not None
        remaining, flag = failure
        return _row(
            "claude",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,),
        )
    failure = _failed_record(record)
    if failure is not None:
        remaining, flag = failure
        return _row(
            "claude",
            account=account,
            remaining=remaining,
            reset_at=reset_at,
            flags=(flag,),
        )

    parts = []
    walled = False
    for title, key in (
        ("session", "session"),
        ("week", "weekly"),
        ("sonnet", "weekly_sonnet"),
    ):
        remaining_percent = _first_numeric(
            record.get(f"{key}_remaining_percent"),
            usage_mapping.get(f"{key}_remaining_percent"),
        )
        used_percent = _first_numeric(
            record.get(f"{key}_used_percent"),
            usage_mapping.get(f"{key}_used_percent"),
        )
        nested = usage_mapping.get(key)
        if isinstance(nested, Mapping):
            nested_text, nested_remaining, nested_used = _usage_remaining(nested)
            if remaining_percent is None and used_percent is None and nested_text:
                parts.append(f"{title} {nested_text}")
                walled = walled or (
                    nested_remaining is not None and nested_remaining <= 0
                )
                walled = walled or (nested_used is not None and nested_used >= 100)
                continue
        if remaining_percent is None and used_percent is not None:
            remaining_percent = _percent_remaining(used_percent)
        if remaining_percent is None:
            continue
        parts.append(f"{title} {_format_number(remaining_percent)}%")
        walled = walled or remaining_percent <= 0 or (
            used_percent is not None and used_percent >= 100
        )

    if parts:
        remaining = ", ".join(parts)
    else:
        remaining, remaining_value, used = _usage_remaining(usage)
        if not remaining:
            # A login the reader confirmed is healthy but carries no usage
            # numbers (the fast --skip-tui pass) is "ok", not "unknown" - the
            # login state IS known, only the percentages are missing.
            healthy = status == "ok" or record.get("logged_in") is True
            remaining = "ok" if healthy else "unknown"
        walled = walled or (
            remaining_value is not None and remaining_value <= 0
        )
        walled = walled or (used is not None and used >= 100)
    return _row(
        "claude",
        account=account,
        remaining=remaining,
        reset_at=reset_at,
        flags=("walled",) if walled else (),
    )


NORMALIZERS = {
    "codex": _normalize_codex,
    "grok": _normalize_grok,
    "muse": _normalize_muse,
    "kimi": _normalize_kimi,
    "cursor": _normalize_cursor,
    "claude": _normalize_claude,
}


def normalize_payload(
    spec: ReaderSpec,
    payload: object,
    *,
    now: float | None = None,
) -> list[dict[str, object]]:
    """Normalize one reader payload, accepting a single mapping as drift."""
    current_time = time.time() if now is None else now
    if isinstance(payload, Mapping):
        records = [payload]
    elif isinstance(payload, list):
        records = payload
    else:
        return [unavailable_row(spec.provider)]

    if spec.key == "grok":
        records = _fold_stale_grok_host(records)

    normalizer = NORMALIZERS[spec.key]
    rows = []
    for record in records:
        if not isinstance(record, Mapping):
            continue
        row = normalizer(record, current_time)
        _apply_reported_headroom(row, record)
        if spec.key == "grok" and record.get("stale_host_token"):
            _note_stale_host_token(row)
        for key in ("probed_at", "measured_at", "checked_at", "updated_at"):
            observed_at = parse_reset(record.get(key))
            if observed_at is not None:
                row["_probed_at"] = observed_at
                break
        rows.append(row)
    return rows or [unavailable_row(spec.provider)]


def run_reader(
    spec: ReaderSpec,
    *,
    readers_dir: Path = DEFAULT_READERS_DIR,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    now: float | None = None,
    deep: bool = False,
) -> list[dict[str, object]]:
    """Run one optional reader; every failure becomes one unavailable row."""
    # Operator-local variants intentionally shadow readers bundled with the package.
    reader_path = readers_dir / spec.filename
    try:
        if not reader_path.is_file():
            reader_path = PACKAGE_READERS_DIR / spec.filename
            if not reader_path.is_file():
                return [unavailable_row(spec.provider)]
        completed = subprocess.run(
            [sys.executable, str(reader_path), "--json", *spec.args_for(deep)],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
        # A nonzero exit with parseable rows is a reader REPORTING problems
        # (stale logins, cooling seats), not failing to report - keep the rows.
        try:
            payload = json.loads(completed.stdout)
        except (json.JSONDecodeError, ValueError):
            return [unavailable_row(spec.provider)]
        if completed.returncode != 0 and not payload:
            return [unavailable_row(spec.provider)]
        return normalize_payload(spec, payload, now=now)
    except subprocess.TimeoutExpired:
        return [timed_out_row(spec.provider)]
    except (OSError, UnicodeError, ValueError):
        return [unavailable_row(spec.provider)]
    except Exception:
        return [unavailable_row(spec.provider)]


def collect_usage(
    *,
    readers_dir: Path = DEFAULT_READERS_DIR,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    reader_specs: Sequence[ReaderSpec] = READERS,
    now: float | None = None,
    deep: bool = False,
    ledger_records: Sequence[Mapping[str, object]] | None = None,
) -> list[dict[str, object]]:
    current_time = time.time() if now is None else now
    rows = []
    for spec in reader_specs:
        spec_rows = run_reader(
                spec,
                readers_dir=readers_dir,
                timeout_s=timeout_s,
                now=current_time,
                deep=deep,
            )
        for row in spec_rows:
            probed_at = parse_reset(row.pop("_probed_at", None))
            if probed_at is None:
                probed_at = current_time
            row["evidence"] = {
                "probe": {
                    "source": SOURCE_PROBE,
                    "state": _probe_state(row),
                    "observed_at": probed_at,
                },
                "dispatch": None,
                "conflict": False,
                "verdict": HEADROOM_UNKNOWN,
                "winner": None,
            }
            rows.append(row)
    if ledger_records is None:
        try:
            ledger_records = goalflight_ledger.read_records(vanished="absent")
        except (OSError, ValueError):
            ledger_records = []
    return overlay_dispatch_evidence(rows, ledger_records)


def _probe_state(row: Mapping[str, object]) -> str:
    flags = set(row.get("flags") or []) if isinstance(row.get("flags"), list) else set()
    if "walled" in flags:
        return "walled"
    if "auth-broken" in flags:
        return "auth_broken"
    if "timeout" in flags:
        return "timed_out"
    if "unavailable" in flags:
        return "unavailable"
    return "reported"


def _record_account(record: Mapping[str, object]) -> str | None:
    for key in ("effective_account", "account"):
        value = _label(record.get(key))
        if value and value != "default":
            return value
    return None


def _record_provider(record: Mapping[str, object]) -> str | None:
    provider = goalflight_rate_pressure.provider_for(str(record.get("agent") or ""))
    return {
        "openai": "codex",
        "xai": "grok",
        "moonshot": "moonshot",
        "cursor": "cursor",
        "anthropic-session": "claude",
        "anthropic-cli-acp": "claude",
        "anthropic-api": "claude",
    }.get(str(provider or ""))


def _record_observed_at(record: Mapping[str, object]) -> float | None:
    for key in ("ended_at", "updated_at", "started_at"):
        parsed = parse_reset(record.get(key))
        if parsed is not None:
            return parsed
    return None


def _record_evidence_value(record: Mapping[str, object], key: str) -> object:
    for source in (
        record,
        record.get("reason"),
        record.get("error"),
        record.get("outcome"),
    ):
        if isinstance(source, Mapping) and source.get(key) not in (None, ""):
            return source.get(key)
    return None


def _dispatch_outcome(record: Mapping[str, object]) -> dict[str, object] | None:
    state = str(record.get("state") or record.get("terminal_state") or "")
    observed_at = _record_observed_at(record)
    if state in goalflight_dispatch_states.SUCCESS_TERMINAL_RECORD_STATES:
        return {
            "source": "dispatch",
            "state": "served",
            "observed_at": observed_at,
            "reset_at": None,
            "retry_after": None,
            "dispatch_id": record.get("dispatch_id"),
        }
    kind = goalflight_dispatch_states.limit_kind_for_record(record)
    if kind is None:
        return None
    return {
        "source": "dispatch",
        "state": goalflight_dispatch_states.limit_state_for_kind(kind),
        "limit_kind": kind,
        "observed_at": observed_at,
        "reset_at": _record_evidence_value(record, "reset_at"),
        "retry_after": _record_evidence_value(record, "retry_after"),
        "dispatch_id": record.get("dispatch_id"),
    }


def _measurable_probe_claim(probe: Mapping[str, object] | None) -> str | None:
    """Healthy/exhausted from a taken probe, or None if the probe could not run.

    reported → healthy, walled → exhausted. unavailable / timeout / auth
    failure mean the probe was not a headroom measurement.
    """
    if not isinstance(probe, Mapping):
        return None
    return _PROBE_HEADROOM.get(str(probe.get("state") or ""))


def _measurable_dispatch_claim(dispatch: Mapping[str, object] | None) -> str | None:
    if not isinstance(dispatch, Mapping):
        return None
    return _DISPATCH_HEADROOM.get(str(dispatch.get("state") or ""))


def headroom_verdict(
    probe: Mapping[str, object] | None,
    dispatch: Mapping[str, object] | None,
) -> dict[str, object]:
    """Pick healthy / exhausted / unknown from probe vs dispatch.

    The newer measurable source wins. Freshness is compared explicitly on
    ``observed_at``. Equal timestamps prefer the probe (it is the attempt to
    measure the present).

    If the probe cannot be taken (network down, endpoint unreachable, timeout),
    the verdict is UNKNOWN even when a dispatch exhaustion record exists.
    Promoting that record would freeze a prediction a later probe may already
    have contradicted — the stall this function exists to prevent. The
    dispatch row stays attached as evidence; it is not the verdict. Fail-open
    for DISPLAY (do not render healthy, do not render exhausted). Drain
    gating fails the other way: an unknown probe keeps a stored not_before
    because the wall flag is then the only remaining evidence.
    """
    probe_claim = _measurable_probe_claim(probe)
    dispatch_claim = _measurable_dispatch_claim(dispatch)
    probe_at = parse_reset(
        probe.get("observed_at") if isinstance(probe, Mapping) else None
    )
    dispatch_at = parse_reset(
        dispatch.get("observed_at") if isinstance(dispatch, Mapping) else None
    )

    if probe_claim is None:
        return {
            "verdict": HEADROOM_UNKNOWN,
            "winner": None,
            "observed_at": probe_at,
        }
    if dispatch_claim is None:
        return {
            "verdict": probe_claim,
            "winner": SOURCE_PROBE,
            "observed_at": probe_at,
        }
    if probe_at is None or dispatch_at is None:
        # Ordering cannot be proven. Trust the probe that was taken rather
        # than a dispatch record of unknown age.
        return {
            "verdict": probe_claim,
            "winner": SOURCE_PROBE,
            "observed_at": probe_at,
        }
    if dispatch_at > probe_at:
        return {
            "verdict": dispatch_claim,
            "winner": SOURCE_DISPATCH,
            "observed_at": dispatch_at,
        }
    return {
        "verdict": probe_claim,
        "winner": SOURCE_PROBE,
        "observed_at": probe_at,
    }


def _apply_headroom_to_row(
    row: dict[str, object],
    verdict_info: Mapping[str, object],
    dispatch: Mapping[str, object] | None,
) -> None:
    """Make remaining/flags follow the winning source, not the stale one."""
    verdict = verdict_info.get("verdict")
    winner = verdict_info.get("winner")
    flags = (
        list(row.get("flags") or []) if isinstance(row.get("flags"), list) else []
    )
    if verdict == HEADROOM_EXHAUSTED:
        if "walled" not in flags:
            flags.append("walled")
        if winner == SOURCE_DISPATCH:
            row["remaining"] = "exhausted"
            row["used"] = None
            reset_at = parse_reset(
                dispatch.get("reset_at") if isinstance(dispatch, Mapping) else None
            )
            if reset_at is not None:
                row["reset_at"] = reset_at
    elif verdict == HEADROOM_HEALTHY:
        flags = [flag for flag in flags if flag != "walled"]
        if winner == SOURCE_DISPATCH:
            remaining = str(row.get("remaining") or "")
            if remaining.startswith("0%") or remaining in {"exhausted", "0"}:
                row["remaining"] = "ok"
                row["used"] = None
    elif verdict == HEADROOM_UNKNOWN:
        # Do not inherit a wall from a dispatch record we refused to promote,
        # and do not invent a healthy percentage.
        flags = [flag for flag in flags if flag != "walled"]
        # An unmeasurable probe means "could not measure", not "not usable".
        # A dispatch that SERVED is positive evidence this seat works, and
        # "unavailable" is the same text a missing or broken reader produces,
        # so leaving it there makes a healthy account indistinguishable from a
        # dead one and hides real capacity at the moment it is most needed.
        #
        # The verdict stays UNKNOWN on purpose: headroom is still unmeasured
        # and drain gating depends on that reading. Only the rendered row
        # changes, and it never gains a percentage -- service proves the seat
        # is usable, not how much is left in it.
        #
        # Deliberately narrow. An exhaustion record is still never promoted
        # (see headroom_verdict), and an auth failure stays actionable however
        # recently a dispatch served, because a credential that lapsed after
        # that dispatch is exactly the case the operator must still be told
        # about. Only the plain "could not measure" shape is rewritten.
        if (
            _measurable_dispatch_claim(dispatch) == HEADROOM_HEALTHY
            and str(row.get("remaining") or "") == "unavailable"
        ):
            row["remaining"] = "usable · quota unreadable"
            row["used"] = None
            flags = [flag for flag in flags if flag != "unavailable"]
    row["flags"] = flags


def _evidence_conflicts(
    probe: Mapping[str, object],
    dispatch: Mapping[str, object],
) -> bool:
    """True only when claims disagree AND freshness cannot be compared.

    When both timestamps exist, ``headroom_verdict`` already names the newer
    source. Shouting CONFLICT in that case taught operators to ignore the
    banner. Loud disagreement remains only when ordering cannot be proven.
    """
    probe_claim = _measurable_probe_claim(probe)
    dispatch_claim = _measurable_dispatch_claim(dispatch)
    if probe_claim is None or dispatch_claim is None or probe_claim == dispatch_claim:
        return False
    probe_at = parse_reset(probe.get("observed_at"))
    dispatch_at = parse_reset(dispatch.get("observed_at"))
    return probe_at is None or dispatch_at is None


def not_before_still_gates(
    stored_ts: float | None,
    *,
    now: float,
    headroom: Mapping[str, object] | None,
) -> bool:
    """Whether a frozen not_before still holds against current evidence.

    Re-derived at drain time rather than by mutating the queue: a healthy
    reading taken after the exhaustion that produced the timestamp means the
    prediction is already contradicted, so the entry is eligible this pass.
    The queue file keeps its not_before. Unknown (probe could not be taken)
    keeps the gate — the exhaustion record is then the only remaining
    evidence, and a wall flag is real while it lasts.
    """
    if stored_ts is None or stored_ts <= now:
        return False
    if isinstance(headroom, Mapping) and headroom.get("verdict") == HEADROOM_HEALTHY:
        return False
    return True


def overlay_dispatch_evidence(
    rows: Sequence[dict[str, object]],
    records: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    latest: dict[tuple[str, str], dict[str, object]] = {}
    for record in records:
        provider = _record_provider(record)
        account = _record_account(record)
        outcome = _dispatch_outcome(record)
        if not provider or not account or not outcome:
            continue
        key = (provider, account)
        existing = latest.get(key)
        observed = parse_reset(outcome.get("observed_at")) or float("-inf")
        existing_observed = (
            parse_reset(existing.get("observed_at")) if existing else None
        )
        if existing is None or observed >= (existing_observed or float("-inf")):
            latest[key] = outcome

    out: list[dict[str, object]] = []
    for original in rows:
        row = dict(original)
        evidence = row.get("evidence")
        if not isinstance(evidence, dict):
            evidence = {
                "probe": {
                    "source": SOURCE_PROBE,
                    "state": _probe_state(row),
                    "observed_at": None,
                },
                "dispatch": None,
                "conflict": False,
                "verdict": HEADROOM_UNKNOWN,
                "winner": None,
            }
        account = _label(row.get("account"))
        dispatch = latest.get((str(row.get("provider") or ""), account or ""))
        evidence["dispatch"] = dispatch
        probe = evidence.get("probe") if isinstance(evidence.get("probe"), Mapping) else {}
        verdict_info = headroom_verdict(probe, dispatch)
        evidence["verdict"] = verdict_info["verdict"]
        evidence["winner"] = verdict_info["winner"]
        evidence["conflict"] = bool(
            dispatch and _evidence_conflicts(probe, dispatch)
        )
        _apply_headroom_to_row(row, verdict_info, dispatch)
        row["evidence"] = evidence
        out.append(row)
    return out


def humanize_delta(seconds: float) -> str:
    if seconds < 0:
        return "not ordered"
    minutes = seconds / 60
    if minutes < 90:
        return f"{int(minutes)}m"
    hours = seconds / 3600
    if hours < 48:
        return f"{hours:.1f}h"
    return f"{hours / 24:.1f}d"


def _local_reset(reset_at: float) -> str:
    try:
        return datetime.fromtimestamp(reset_at).astimezone().strftime("%b %d %H:%M")
    except (OSError, OverflowError, ValueError):
        return "—"


def _provider_account(row: Mapping[str, object]) -> str:
    provider = str(row.get("provider") or "unknown")
    account = _label(row.get("account"))
    return f"{provider} {account}" if account else provider


def _observed_text(value: object, *, now: float) -> str:
    observed_at = parse_reset(value)
    if observed_at is None:
        return "unknown time"
    if observed_at > now:
        return "implausible time"
    local = datetime.fromtimestamp(observed_at).astimezone().strftime("%b %d %H:%M")
    return f"{local}, age {humanize_delta(now - observed_at)}"


def _winner_text(evidence: Mapping[str, object]) -> str:
    verdict = evidence.get("verdict") or HEADROOM_UNKNOWN
    winner = evidence.get("winner")
    if winner == SOURCE_PROBE:
        source = "probe"
    elif winner == SOURCE_DISPATCH:
        source = "dispatch"
    else:
        source = "none"
    return f"winner: {source} → {verdict}"


def _evidence_text(row: Mapping[str, object], *, now: float) -> str:
    evidence = row.get("evidence") if isinstance(row.get("evidence"), Mapping) else {}
    probe = evidence.get("probe") if isinstance(evidence.get("probe"), Mapping) else {}
    probe_state = probe.get("state") or _probe_state(row)
    parts = [
        _winner_text(evidence),
        f"probe: {probe_state} (as of {_observed_text(probe.get('observed_at'), now=now)})",
    ]
    dispatch = evidence.get("dispatch") if isinstance(evidence.get("dispatch"), Mapping) else None
    if dispatch:
        dispatch_text = (
            f"dispatch: {dispatch.get('state') or 'unknown'} "
            f"(as of {_observed_text(dispatch.get('observed_at'), now=now)})"
        )
        reset_at = parse_reset(dispatch.get("reset_at"))
        if reset_at is not None:
            dispatch_text += f", reset {_local_reset(reset_at)}"
        retry_after = _number(dispatch.get("retry_after"))
        if retry_after is not None:
            dispatch_text += f", retry-after {humanize_delta(retry_after)}"
        parts.append(dispatch_text)
    else:
        parts.append("dispatch: none")
    prefix = "⚠CONFLICT — " if evidence.get("conflict") is True else ""
    return prefix + "; ".join(parts)


def soonest_reset(
    rows: Sequence[Mapping[str, object]],
    *,
    now: float | None = None,
) -> Mapping[str, object] | None:
    current_time = time.time() if now is None else now
    upcoming = []
    for row in rows:
        reset_at = parse_reset(row.get("reset_at"))
        if reset_at is not None and reset_at > current_time:
            upcoming.append((reset_at, row))
    return min(upcoming, key=lambda item: item[0])[1] if upcoming else None


def render_table(
    rows: Sequence[Mapping[str, object]],
    *,
    now: float | None = None,
    capacity_rows: Mapping[str, Mapping[str, object]] | None = None,
) -> str:
    current_time = time.time() if now is None else now
    headers = (
        "PROVIDER/ACCOUNT",
        "USED",
        "RESETS (local HH:MM)",
        "EVIDENCE",
    )
    display_rows = []
    for row in rows:
        flags = row.get("flags")
        flag_text = ""
        if isinstance(flags, list):
            rendered = [FLAG_TEXT[flag] for flag in flags if flag in FLAG_TEXT]
            if rendered:
                flag_text = f"  {' '.join(rendered)}"
        # Prefer the consumed reading; fall back to the existing text for
        # rows that carry no numeric percentage at all.
        reading = row.get("used") or row.get("remaining") or "unknown"
        seatd_detail = ""
        if str(row.get("provider") or "") == "codex":
            account = _label(row.get("account"))
            if account:
                try:
                    import goalflight_dispatch as dispatch

                    reason = dispatch._codex_seat_admission_reason(account)
                except Exception:
                    reason = None
                if reason is not None:
                    seatd_detail = f" · seatd: {reason}"
        remaining = f"{reading}{flag_text}{seatd_detail}"
        reset_at = parse_reset(row.get("reset_at"))
        reset_text = "—"
        if reset_at is not None:
            local = _local_reset(reset_at)
            reset_text = f"{local}  ({humanize_delta(reset_at - current_time)})"
        display_rows.append(
            (
                _provider_account(row),
                remaining,
                reset_text,
                _evidence_text(row, now=current_time),
            )
        )

    widths = [
        max([len(headers[index]), *(len(row[index]) for row in display_rows)])
        for index in range(len(headers))
    ]
    lines = [
        "  ".join(value.ljust(widths[index]) for index, value in enumerate(headers))
    ]
    lines.extend(
        "  ".join(value.ljust(widths[index]) for index, value in enumerate(row))
        for row in display_rows
    )
    lines.append("---")
    if capacity_rows:
        lines.append("capacity by account:")
        for key, capacity in sorted(capacity_rows.items()):
            cap_text = (
                "cap=0 (out of rotation)"
                if capacity.get("base_cap") == 0
                else f"cap={capacity.get('cap', '?')}"
            )
            lines.append(
                f"{key}: active={capacity.get('active', 0)} "
                f"weight={capacity.get('active_weight', 0)} "
                f"{cap_text} "
                f"remaining={capacity.get('remaining', 0)}"
            )

    soonest = soonest_reset(rows, now=current_time)
    if soonest is None:
        lines.append("soonest reset: none")
    else:
        reset_at = parse_reset(soonest.get("reset_at"))
        assert reset_at is not None
        lines.append(
            f"soonest reset: {_provider_account(soonest)} "
            f"in {humanize_delta(reset_at - current_time)} "
            f"({_local_reset(reset_at)})"
        )
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Show provider headroom and the soonest upcoming reset."
    )
    parser.add_argument("--json", action="store_true", help="emit normalized JSON rows")
    parser.add_argument(
        "--deep",
        action="store_true",
        help=(
            "let slow readers run their full capture so Claude rows carry "
            "headroom and reset times (minutes, not seconds)"
        ),
    )
    parser.add_argument(
        "--readers-dir",
        type=Path,
        default=DEFAULT_READERS_DIR,
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    now = time.time()
    rows = collect_usage(
        readers_dir=args.readers_dir,
        timeout_s=DEEP_TIMEOUT_S if args.deep else DEFAULT_TIMEOUT_S,
        now=now,
        deep=args.deep,
    )
    live_worker_summary = goalflight_traffic.live_workers_by_model()
    if args.json:
        print(
            json.dumps(
                {"rows": rows, goalflight_traffic.JSON_KEY: live_worker_summary},
                indent=2,
            )
        )
    else:
        try:
            import goalflight_capacity
        except Exception:
            capacity_rows = None
        else:
            capacity_rows = goalflight_capacity.account_capacity_status()
        print(render_table(rows, now=now, capacity_rows=capacity_rows))
        print(goalflight_traffic.live_mix_pointer(live_worker_summary))
        try:
            import goalflight_messages
        except Exception:
            pass
        else:
            goalflight_messages.emit_controller_mail_notice(
                project_root=Path.cwd(),
            )
            goalflight_messages.emit_controller_milestone_notice(
                project_root=Path.cwd(),
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
