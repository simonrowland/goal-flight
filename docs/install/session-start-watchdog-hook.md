# Install the SessionStart event-wake recovery hook

Goal Flight uses event wakes for normal controller work. A claimed controller prefers one supervised feed; only a controller confirmed to be unsupervised backgrounds an ownership listener, while an unclaimed fixed-set controller backgrounds `goalflight_status.py --wait <ids>`. A live supervisor is restarted and UNKNOWN supervision is resolved before any direct component is armed. These wake promptly for owned worker terminal/escalation events and addressed mail; the canonical operating rule lives in `protocols/dispatch-routing.md` and `commands/execute.md`.

Claude Code also has an hourly, self-suspending in-session cron as crash recovery. Its only job is to recover when the controller or background event wait was lost. If a live event wait already covers the session's in-flight dispatches, the cron reports that fact and does nothing else. The hourly interval bounds recovery of a lost event path to 60 minutes while avoiding a polling work loop.

The cron is not durable: app restart, software update, or reboot clears it. The SessionStart hook is durable configuration. On a fresh session in the goal-flight repo, it conservatively detects active or recent Goal Flight work. A session only receives controller recovery context and attempts the controller lease claim when at least one of `GOALFLIGHT_CONTROLLER_LABEL`, `GOALFLIGHT_CONTROLLER_PID`, or `GOALFLIGHT_CONTROLLER_SESSION_ID` is set to a non-blank value. Other sessions receive one handoff line and do not claim the lease; a controller reclaims through `/goal-flight resume`. New dispatches arm or retain the wait; they do not re-arm the cron.

## Files

- Hook: `scripts/hooks/goalflight-session-start-watchdog.sh`
- Canonical watchdog prompt: `templates/goalflight-watchdog-prompt.md`
- Claude Code plugin hook config: `hooks/hooks.json`

The hook only emits context when the session cwd is under this repo and at least one active/recent signal exists:

- a `running` dispatch status under `/tmp/goal-flight-*/dispatch/*.status.json` for this repo
- a `docs-private/RESUME-NOTES-*.md` modified within two days
- `scripts/goalflight_session_status.py --text` reports an active session

Without an explicit controller opt-in, the emitted context for an active run is one line:

```text
A goal-flight run is active in this project; this session is not its controller. A controller re-claims with /goal-flight resume.
```

When activity cannot be determined, it emits the equivalent one-line handoff beginning `Goal Flight activity could not be determined`. With no active or recent signal, or when the cwd is outside this repo, it prints nothing. An opted-in controller gets the existing ownership and event-wake guidance.

## Claude Code specificity

This hook does not launch the event wait or call `CronCreate`. Hooks are shell commands; background tasks, `CronCreate`, `CronList`, and `CronDelete` belong to the opted-in Claude Code controller session. The hook injects the event-wake and hourly fallback guidance only for that session.

Installing the Claude Code Goal Flight plugin loads `hooks/hooks.json`; no user-global `~/.claude/settings.json` edit is required for this hook. For local development without the plugin, copy the same `SessionStart` entry into `.claude/settings.json` and replace `${CLAUDE_PLUGIN_ROOT}` with `${CLAUDE_PROJECT_DIR}`.

Codex, grok, Cursor, and OpenCode orchestrators need equivalent background event-wake and crash-recovery capabilities. Track those as per-host adapter `wake` or `watchdog` capabilities, as sketched in `docs-private/research/2026-05-31-watchdog-injection-plan.md`; do not assume Claude Code cron tools exist outside Claude Code.

## Check

Run:

```bash
scripts/hooks/goalflight-session-start-watchdog.sh --self-test
```

Expected:

```text
PASS: goalflight-session-start-watchdog self-test
```

The self-test proves the one-line handoff for an active run without controller opt-in, the canonical watchdog prompt contract, recent resume-note injection, no-active-run silence, and out-of-scope silence. Controller-claim behavior is covered by `tests/python/test_rearm_hint_supervisor.py`.
