---
name: goal-flight
version: 1.7.8
description: "Use when the user invokes /goal-flight or asks for Goal Flight to plan, dispatch, review, recover, or resume a long-running orchestrated repository run from file-backed state."
when_to_use: "User invoked /goal-flight, or asked to start, resume, or recover a Goal Flight orchestrated run. Not for generic coding or one-off edits."
disable-model-invocation: true
---

> ⚠️ **Read this skill end-to-end, including Worker Routing, State, and Context Discipline** before acting; also read Do Not. The back half carries routing, state, marker, rate-limit, permission, and safety contracts.

Frontier-tier controllers: this core is complete; proceed on it alone. Other controllers — and any controller that catches itself about to violate a rule it just read — load `protocols/guidance-extended.md` before continuing. That file elaborates only (worked examples, expanded rationale); every rule and fact lives in this core, and any rule found only there must be moved back here.

This checked-in `SKILL.md` is compiled from `docs/controller-behaviours.md` and is the Claude Code-compatible wrapper for the portable core; keep front matter and `allowed-tools` compatible until generated wrappers own host bindings, tool names, invocation details, and packaging.

## Activation Check

**Is goal-flight active here?** Before auto-loading, run
`python3 <skill-root>/scripts/goalflight_session_status.py --text`. If verdict
is "no active goal-flight session", you are NOT in a goal-flight run; do
regular coding without the back half.
Load end-to-end only for an "active" verdict or when the user invokes
`/goal-flight <command>`.

`<skill-root>` = this repo when working in goal-flight itself; for downstream projects it is the installed skill checkout (see per-host pointers) — resolve it before running scripts.

**Skill-freshness + designated-controller check.** If a prior-invocation
reminder exists and you cannot quote this preamble verbatim, reload State's
canonical resume order before acting. Compare
`scripts/goalflight_session_status.py --ensure-session` with the active queue's
`current_session.id`: match means you are designated orchestrator; mismatch
means surface to the user before claiming.
Extended: `protocols/guidance-extended.md` §activation-check

## Per-host pointers

Installed wrapper paths for non-native orchestrators:
If you are a non-Claude orchestrator (codex, grok, grok-bot, cursor, opencode), load your
host wrapper first, then root `SKILL.md` as canonical workflow:

| Host | Installed wrapper path |
|---|---|
| codex | `~/.codex/plugins/cache/goal-flight/goal-flight/<version>/skills/goal-flight/SKILL.md` or `~/.codex/skills/goal-flight/SKILL.md` |
| cursor | `.cursor/skills/goal-flight/SKILL.md`, `~/.cursor/skills/goal-flight/SKILL.md`, or `~/.agents/skills/goal-flight/SKILL.md` |
| grok | `~/.grok/skills/goal-flight/SKILL.md` or generated path from `configs/grok/skills/goal-flight/SKILL.md` |
| grok-bot | `/home/box/agent-data/workflows/goal-flight/SKILL.md` (workflows library; `GOALFLIGHT_GROK_BOT_WORKFLOWS` override) or `configs/grok-bot/skills/goal-flight/SKILL.md` |
| opencode | `.opencode/skills/goal-flight/SKILL.md`, `~/.config/opencode/skills/goal-flight/SKILL.md`, or `~/.agents/skills/goal-flight/SKILL.md` |

**Stale-wrapper warning:** non-native hosts hold a *copy* of `SKILL.md`. If
the source repo updated and `./install.sh <host>` was not re-run, the
installed copy is stale. Repository `SKILL.md` is canonical — when wrappers
disagree, trust the repo. Doctor probes the divergence; re-run install to resync.

**Windows (native host):** read/plan only — native worker dispatch (ACP / bash-tail)
is POSIX/WSL-only; use the `bin/goalflight.cmd` / `bin/goalflight.ps1` launchers and
see `docs/hosts/windows.md`.

Load order: `AGENTS.md` -> installed host wrapper -> repository `SKILL.md` ->
only the invoked `commands/*.md` plus referenced `protocols/*.md`.
Companion tools: gstack `/review` is the canonical chunk reviewer; gstack
`/challenge` is the adversarial frame. Use `prompts/gstack-*.md` only if gstack is absent.
context-mode stores and searches large outputs.
Orchestrator behaviour probes run through portable host adapters, not host-specific print-mode shortcuts.

## Navigation map: behaviour -> SKILL anchor -> protocol/script

| Topic | SKILL anchor | Protocol/script |
|---|---|---|
| **is goal-flight active here?** | preamble above | `scripts/goalflight_session_status.py --text` |
| status/doctor preflight | Session Pre-Flight | `protocols/session-preflight.md`, `scripts/goalflight_status.py --wait <ids>`, `scripts/goalflight_doctor.py` |
| **in-flight dispatch monitoring** | Session Pre-Flight | `scripts/goalflight_status.py`/`--wait <ids>`, `scripts/goalflight_watch.py`, `scripts/watch-dispatch-tail.sh` |
| **active leases / what's in flight** | Capacity and rate limits | `scripts/goalflight_capacity.py status` (surfaces adaptive walkback) |
| **per-chunk status snapshot** | Session Pre-Flight | `scripts/goalflight_chunk_summary.py --slug <slug> --json` |
| autonomous throughput | Autonomous throughput | `commands/execute.md`, `commands/goal.md` |
| pre-dispatch premise scouting | Dispatch Model, Worker Routing | `protocols/scout.md` |
| **chat as requirements** | Chat as requirements | `commands/goal.md`, `protocols/user-status-cadence.md` |
| context lints | Autonomous throughput | `protocols/engagement-lint.md`, `foreground-duration-hook.md` |
| user-status-cadence | User progress reporting | `protocols/user-status-cadence.md` |
| project state layout | State | `protocols/project-state-layout.md` |
| task lifecycle/store behaviour | State | `protocols/task-lifecycle.md` |
| dashboard/task views | User progress reporting | `protocols/progress-dashboard.md` |
| chunk-vs-milestone review | Review layers | `protocols/chunk-review.md`, `protocols/milestone-review.md` |
| **bug-class mining / backwards sweeps** | Review layers | `protocols/review-mining.md` |
| dispatch axes | Dispatch Model, Worker Routing | `protocols/dispatch-routing.md` |
| worker context packages / lane pinning | Dispatch Model | `protocols/worker-context-package.md` |
| worker permissions | Worker Routing | `scripts/goalflight_acp_run.py`, doctor `--worker-write-probe`, `scripts/install_claude_acp_patch.sh` |
| **worker blocked: orchestrator takeover** | Worker Routing | `protocols/dispatched-worker-recovery.md` |
| **dead worker: resume or redispatch** | Dispatch Model | `protocols/dispatch-resume.md`, `scripts/goalflight_dispatch.py resume <id>` |
| rate limits & caps | Capacity and rate limits | `scripts/goalflight_capacity.py`, `scripts/goalflight_rate_pressure.py` |
| **remote CI runner and matched-pair gate** | Remote CI | `protocols/remote-ci.md`, `docs/remote-ci-runbook.md`, `scripts/goalflight_remote_ci.py` |
| worker markers | Worker Markers | `protocols/worker-markers.md`, `scripts/goalflight_watch.py` |
| resume/compaction | State | `commands/resume.md`, `protocols/state-handoff.md`, `scripts/goalflight_session_status.py` |
| context discipline | Context Discipline | context-mode, `scripts/goalflight_*.py` |
| **Do Not / safety gates** | Do Not | (read-end-to-end is load-bearing for safety) |
| extended controller guidance | preamble | `protocols/guidance-extended.md` |

## Orchestrator Contract

Use this wrapper for decomposed implementation, long refactors, review flights,
resumable queues, or unattended dispatch. The orchestrator manages context and
verification; keep files, logs, and worker transcripts out of conversation.
Context is scarce: delegate iteration so only converged conclusions return.

Always:
- read the invoked command file and only its referenced protocols
- run helpers for machine facts, status, logs, capacity, and tool probes
- keep raw logs and long reviews in files; reason over compact summaries
- Analyze/search/count/filter with procedural code or context-mode
- Explicit user-directed mission outranks the store frontier: park the queue, register the mission as store tasks, record the parking decision in RESUME-NOTES; do not silently hijack into the old frontier or work outside the store.
- Hosts may defer optional tool schemas (ToolSearch era): load/discover a deferred host or MCP tool's schema before first use; do not assume preload.

Never load fork, ACP, corpus, review, or tool-specific details just because the
skill loaded. Load those protocols on demand.

Search inside your own worktree with `git ls-files`, `rg --files`, or `rg <pattern>`.
Never run `find` or recursive globbing above your worktree: not from a repo root that contains `worktrees/`,
`$HOME`, `~/.goal-flight`, `/tmp`, `/private/tmp`, or `$TMPDIR`.
For a file outside your worktree, use its known path.
Use `$TMPDIR` for scratch files, logs and browser profiles; it is the dispatch scratch directory or a private child. Do not create
`/tmp/<name>` or `/private/tmp/<name>` entries. Prefer reading another revision in place with
`git -C <seat> show <rev>:<path>`, `git -C <seat> diff`,
`git -C <seat> grep`, or `git -C <seat> ls-tree`; do not check out a copy
just to read it. If `git -C <repo> rev-parse --is-shallow-repository` prints
`true`, do not clone; read in place or use an APFS clone with `cp -c -R` below.
When code must run at another commit in a non-shallow repo, make ONE scratch checkout
with `git clone --shared -q --no-hardlinks <repo> "$TMPDIR/<name>"` and delete it
when done. It borrows objects from the source repo and can break if they are
pruned. On APFS, copy a worktree with `cp -c -R <src> "$TMPDIR/<name>"`, then
delete the copied `.git` because it points back to the source repo. Avoid plain
`cp -R` and `rsync` of the repo. Delete every copy you made before your final response:
scratch is not reclaimed promptly.
Start headless Chrome or Chromium with `--use-mock-keychain` and `--user-data-dir` under `$TMPDIR`; Grok and Cursor account homes have no keychain, so Chrome may show a dialog on the owner's screen.

Remote shell safety:
- For another host, send the script on stdin (`ssh host /bin/bash -s <<'EOF'`) or make the entire script one quoted command, e.g. `ssh host 'set -eu; cmd'`.
- Never run `ssh host bash -c '…'` with the script as a separate argument or wrap inner `bash -c` in one string (`ssh host "/bin/bash -c set -eu; cmd"`): ssh rejoins arguments, so `bash -c` gets only its first word.
- As a result, `set`, `env`, or `printenv` can run without arguments and print every variable.
- Never run bare `set`, `env`, `printenv`, `export -p`, or `declare -p` on a remote host or anywhere output is logged.
- Never print a credential or secret by name (`printenv NAME`, `declare -p NAME`, `echo "$NAME"`, or similar); check presence only with `[ -n "${NAME+x}" ] && echo NAME is set`, never values.

## Session Pre-Flight

For non-trivial commands, use `protocols/session-preflight.md`.

```bash
python3 <skill-root>/scripts/goalflight_session_status.py --controller-startup --controller-pid-from-ancestry
python3 <skill-root>/scripts/goalflight_status.py
```
Use doctor when readiness is unknown or changed:

```bash
python3 <skill-root>/scripts/goalflight_doctor.py --project-root "$PWD" --json
```

Surface only actionable warnings: install ambiguity, missing required tool,
capacity cooldown, stale dispatch, surplus worker-like process, or fingerprint
drift against an in-flight queue.
Mail is journal-assigned, not a private file: `relay --new` peeks without acknowledging, `goalflight_session_status.py --list-controllers` lists leases, `post --to-controller` sends, and a generation-bound one-shot `listen` wakes. See `protocols/controller-mail.md`.

## Commands

| Command | File | Required protocols |
|---|---|---|
| `/goal-flight init <topic>` | `commands/init.md` | `session-preflight`, `tool-readiness`, `premises`, `scout`, `state-handoff` |
| `/goal-flight decompose-plan [<plan>]` | `commands/decompose-plan.md` | `premises`, `dispatch-routing`, `scout` |
| `/goal-flight ask-questions [<scope>]` | `commands/ask-questions.md` | `dispatch-routing` |
| `/goal-flight execute [--parallel <N>]` | `commands/execute.md` | `dispatch-routing`, `worker-markers`, `scout`, `state-handoff`, `user-status-cadence`, `chunk-review`, `milestone-review`; add `worktrees-parallel` for `--parallel` |
| `/goal-flight doctor` | `commands/doctor.md` | `tool-readiness` |
| `/goal-flight migrate [<flags>]` | `commands/migrate.md` | `project-state-layout`, `task-lifecycle` |
| `/goal-flight build-corpus [<flags>]` | `commands/build-corpus.md` | corpus docs referenced there |
| `/goal-flight resume` | `commands/resume.md` | `session-preflight`, `state-handoff` |
| `/goal-flight goal <SLUG>` | `commands/goal.md` | none |
| `/goal-flight usage` | `commands/usage.md` | none |
| `/goal-flight traffic` | `commands/traffic.md` | none |
| `/goal-flight register-codex [<path>]` | `commands/register-codex.md` | `tool-readiness` |
| `/goal-flight update` | `commands/update.md` | `tool-readiness` |
| `/goal-flight validate-dispatch [<slug>]` | `commands/validate-dispatch.md` | `dispatch-routing`, `worker-markers` |
| `/goal-flight validate-queue [<path>]` | `commands/validate-queue.md` | none |

Protocol index: `protocols/README.md`.

## Command danger classification

Full detail + the drainer daemon + the incident writeup: `protocols/dispatch-danger.md`.

**READ-ONLY (safe, free):** `goalflight_task.py status` · `list` · `next` · `show` —
read/derive from the store only. `next` prints the frontier; it does NOT dispatch it.

**⚠ DISPATCHES WORKERS (spawns processes, leases capacity, costs money, may mutate a
worktree):** `/goal-flight execute` and `goalflight_dispatch.py`. The dispatcher
launches one worker immediately in detached mode, waits for the lane's capacity
window, then writes `blocked_capacity`, prints `DISPATCH-BLOCKED`, and exits nonzero
if capacity remains unavailable. Dispatch frontier items individually; there is no
bulk fan-out command.

**Backlog drainer:** the `com.goalflight.drain` launchd daemon runs
`goalflight_dispatch.py drain --json` every ~60s only to finish queue entries created
before direct-only dispatch. The ledger/queue are shared across projects (identify
origin by `project_root`).
`drain --queue-dir <path>` scopes to envelopes already in that directory (it does
not restore ledger orphans into a private dir). Launch one id with
`drain --dispatch-id <id>`.

**Retire a dispatch:** `goalflight_dispatch.py withdraw <id> --reason TEXT
--controller-label <owner>` commits terminal withdrawal before archiving its queue
carrier, so drain cannot restore it. It never kills a live worker. Supports
`--superseded-by <id>`, `--operator`, `--project-root`, `--dry-run`, and `--json`; see
`protocols/dispatch-danger.md`.

## Review layers

Reviews are cut by SUBJECT; `protocols/review-types.md` is operative (two waves
+ 3-cluster pilot). Distinct review layers: executor self-review, Type-1 chunk
review, Type-2 milestone review; Type 3 sweeps class predicates.

| Layer / Type | Gate | Default |
|---|---|---|
| Executor self-review (floor) | Before handoff; self-refutation DRY | seven categories + null hypothesis; every worker states concrete failure conditions and verifies defensively with evidence they are absent; non-trivial: ≥2 concern-diverse lenses as floor, not target. Never replaces Type-1 FIND (field: 9 P1s) |
| Type 1 — patch multi-review | Every commit-worthy chunk | `protocols/review-types.md`: N FIND reviewers → one non-finder FIX executor; pinned findings, per-hunk attribution, fix null hypotheses (`protocols/review-fix-report.md`); controller samples. Default gstack `/review`; `./scripts/autoreview.sh` as a complementary parallel option |
| Type 2 — milestone review | 5 chunks, `[milestone]`, or pre-push | `protocols/milestone-review.md`; milestone/QA bug sweep; adversarial verify; disjoint fix groups |
| Type 3 — dictionary deep-sweep | Each class mint; under-searched predicates | predicate bug sweep; exit at marginal_real_yield ≈ 0 |

On chunk completion, dispatch gstack `/review` before commit; use `/challenge` as the canonical adversarial frame; never hand-roll review prompts. Controller
re-takes the null stance with ≥2 concern-diverse lenses, scaled by complexity.
Review routing follows `protocols/review-types.md`; non-code flights use
`prompts/gstack-*.md`. [RT-005]
Reviewer misses become regression tests, not trust exemptions. Write review rubrics before first wave dispatch.
Save reviews durably under `docs-private/reviews/` or the chunk research dir;
never mine /tmp-only verdicts.
Each NEW bug class triggers MINT-generalize (`protocols/review-mining.md`):
mint, sweep backwards over code and saved reviews, record no-hits, encode the lens.
One catch, one class, one sweep.
Reviews are one-shot; fixes loop to green and re-review; substantive closures get a refutation pass.
Diversify reviewer concern, not just model; scale perspectives by complexity/stakes. Use consolidation review for cross-slice contradictions.
Milestone review is a separate gate from chunk review; status prints chunks since last sweep; skipped due sweep = open liability.

## Nested Review Invocation

Nested gstack reviews run controller-side with the read-only sandbox,
`approval_policy=never`, and closed stdin; never use
`--dangerously-bypass-approvals-and-sandbox`. Apply P3-safe-easy findings inline;
fix P0/P1/P2 before commit. Exact command and output handling: `protocols/chunk-review.md`.

**Reasoning effort is opt-in per dispatch.** Workers inherit the CLI default.
Raise it for reviews, adversarial passes, and hard debugging; the flag checks
the level and model support before launch:

```bash
python3 <skill-root>/scripts/goalflight_dispatch.py --agent codex \
  --reasoning-effort xhigh --prompt-file <brief>
```

Levels: `low`, `medium`, `high`, `xhigh`, `max`, `ultra`. Codex support comes
from `models_cache.json` in the effective Codex launch home (including
per-dispatch homes), using `--model` or the configured/catalog default.
Grok bash/headless support comes from the effective account's
`~/.grok/models_cache.json`, using the requested model or Grok's catalog
default; known model-family fallback sets apply when the cache is missing or
unreadable. Refusals name the selected model and list supported levels.
The flag is preserve-class, so a resumed dispatch keeps its requested level.
Use it with `--agent codex`, `grok-code`, or `grok-research` on the bash route
with no raw `--` command. Grok ACP refuses it because the ACP runner does not
set Grok session options, so passing the value there would silently drop it.
Muse bash dispatch also passes `--reasoning-effort` directly to `muse exec`.
Pass an explicit catalog model id such as `muse-ember-1.0`; model ids are
passed through unchanged, while ids ending in `-contributor` are refused.
Muse runs always use `--contributor-mode off`, and the watcher rejects any
contributor model reported in `run.usage`.
Muse is wrapped by Goal Flight's generated macOS `runner:sandbox-exec`
workspace-write profile; its native proxy-only sandbox is disabled inside
that outer boundary. See `protocols/dispatch-routing.md` for the resume rules.
Other agents, shapes, `--interactive`, or raw commands refuse it.

## Hard Invariants

- Verification first. Every executor prompt starts by checking repo state,
  target files, and assumptions before editing.
- Background anything expected to run longer than 10 seconds; never wrap
  `goalflight_dispatch.py` in `timeout` or a backgrounded subshell (`( ... & )`).
- Subagent / Agent / Task / Explore dispatches whose returns may exceed
  ~5KB MUST write findings to
  `docs-private/research/<date>-<slug>/findings.md` and return a TL;DR +
  severity count, then `READY: <path>` as the **last**
  non-empty line (terminal marker — emit TL;DR/findings before it). Open findings
  only when the TL;DR signals real action.
- Host subagents that cannot write return findings to the controller, which
  persists the file.
- Read >5KB without an expected Edit follow-up within 2 turns → use
  `Agent`/Explore with a defined prompt; do not pull recon bodies into
  controller context.
- Host Agent / Task / Explore are for recon, analysis, and review ONLY — NEVER
  code execution. Code-writing chunks use
  `scripts/goalflight_dispatch.py`, or controller-direct only with held context
  and no fleet stall (Axis 2).
- Out-of-scope findings go to the store's `deferred` lane via `goalflight_task.py capture`.
  Worker-doable findings are worker tasks, not host `spawn_task`/"chip"; capture
  worker RESULT fallout before moving on.
- No `tail -f` in conversation; liveness authority is the aggregate status command, not raw watcher heartbeat fields.
- No worker spawn without capacity consideration.
- No bare `git commit` while workers are in flight — commit guard
  `scripts/goalflight_commit_guard.py` refuses to prevent bundling worker
  WIP. Use `git commit -m '...' -- <files>` with explicit pathspecs.
- No broad `--permission-allow-tool-title-pattern '.*'` without
  `--os-sandbox=read-only` — title-allow layers AFTER hard gates, so
  execute/fetch escalates without sandbox; the warning fires at startup.
- Every long worker or review job needs a ledger/status path.
- Missing or stalled review is inconclusive, not clean.
- Ask the user only for real product/permission blockers, destructive choices,
  or irreducible ambiguity.
- Report progress at least every 15 minutes unless context is tight.
- Workers escalate sandbox / permission / tool blocks via `BLOCKED:` and return to the orchestrator. They do NOT execute workarounds; push and out-of-standard-path commits are the orchestrator's call.
- Keep `docs-private/` private.
Extended: `protocols/guidance-extended.md` §hard-invariants

## Gotchas from session traffic

Evidence: `docs-private/research/goal-flight-gotchas-audit/addendum.md`.

- **Stale skill body on resume.** Reload AGENTS -> host wrapper -> `SKILL.md` -> `commands/resume.md` before queue/status/git.
- **Inline output flood.** Logs/diffs/JSONL/review transcripts -> files/context-mode; read status JSON + TL;DR + `READY: <path>`.
- **Nested review permission trap.** Use bash-tail read-only review (`--sandbox read-only`, `-c approval_policy=never`, `< /dev/null`), not nested ACP.
- **Stdin wedge.** `codex exec` reads stdin to EOF even with a positional prompt; missing `< /dev/null` on bash-tail review hangs.
- **Command-form drift.** Adapter `forbidden_args` + the current invocation override old docs.
- **Worker bypass.** On sandbox/permission/write/commit block, return `BLOCKED:`; alternate delivery is orchestrator-only.
- **Worker recovery:** reconcile identity, status, markers, output, and dirty tree before pinning; use `protocols/dispatch-resume.md` for the full procedure.

## Capacity and rate limits

Check capacity before spawning. Defaults come from
`scripts/goalflight_agent_limits.py` (`DEFAULT_AGENT_CAPS`, imported by
`goalflight_capacity.py`).
Capacity acquire waits on machine, agent, RSS, or cooldown pressure.

Hard caps are RAM/process safeguards, not provider truth. Learn rate pressure from ledger, not constants. `scripts/goalflight_rate_pressure.py` reads recent
ledger failures and emits fallback/halved-cap recommendations after clustered
provider pressure.

Probe workers upward; keep orchestrator provider conservative.
Bound dispatch hangs with idle and quiet timeouts. Terminal leases leave active capacity after completion.

## Autonomous throughput

Goal Flight exists so long work survives compactions and unattended hours. The
orchestrator advances the queue; it does not poll the user for presence.

When the user invoked goal-flight, approved a plan, or gave scope:
- Keep working through code, tests, queue/ledger/resume updates, review, and
  commits until decomposition/execute drains or a real blocker stops it.
- Default is continue, not confirm.
- Do not use engagement prompts or permission-boxes over obvious matters; if an
  action is the obvious next step and not destructive/irreversible/a genuine
  product choice, do it and report.
- Record non-blocking uncertainty in files, then proceed with the plan default.
- Commits during execute follow **one commit per completed chunk**.
- Push to a remote only after the relevant tests pass and the user has permitted publish.

Stop only for `USER-NEED` / `USER-CONFIRM` blockers: permission, destructive
or irreversible action without a plan default, product choice the plan cannot
infer, auth/capacity hard stop, or explicit command gate.
Extended: `protocols/guidance-extended.md` §autonomous-throughput

## Chat as requirements

Treat orchestrator chat as requirements, not inline-edit commands. Mid-session
asks steer architecture or scope: append them to the active goal queue, or
promote scope changes to a plan revision and re-review.

Do not pivot tasks or inline-edit on receipt. Plan first if scope is unsettled;
prepare ambiguous questions before asking. Relay USER-NEED through the
orchestrator, not worker chat. Chat alone is not the backlog.

### In-flight steer mailbox

Steer a live worker via `scripts/goalflight_dispatch.py steer <id> '<msg>'`; `--list` shows mailbox/acks. Bash polls each iteration + before git; ACP delivers at the next turn boundary (mid-turn blocked by the prompt lock). `--interactive` = `--shape acp --permission-mode inline` (relays gated permissions, not auto-decline). Auto-mode write-safety is per-agent: codex-acp gates writes; cursor/grok do NOT (warning fires; pair `--os-sandbox`, macOS-only) — see `docs/acp-push-gate-matrix.md`.

## User progress reporting

Distinct from engagement polling and from worker `STATUS:` markers.

While `execute` has in-flight workers, review jobs, or background verification
(>10s), report event wakes and, if none, sample compact state for a user update
within each 15-minute window unless context is tight. Full rules:
`protocols/user-status-cadence.md`; when tight, append one RESUME-NOTES line.

## Dispatch Model

Two orthogonal axes:
- Iteration: Goal-loop for convergence; one-shot for bounded work; controller-direct needs held context and no fleet stall.
- Goal-loop returns converged result, never draft: plan/act/test/self-review until green.
- Comms shape: `controller-direct`, `acp`, or `bash-tail`.
Dispatch CLI workers via `scripts/goalflight_dispatch.py`, never bare background exec.
### ★ Worker worktrees: use the POOL, never `git worktree add`

```bash
python3 <skill-root>/scripts/goalflight_dispatch.py --agent <ready-agent> --prompt-file p.md
```

**★ VOCABULARY.** A **worktree** is a checkout directory that one writer
occupies at a time. An **account** is a BILLING IDENTITY
(`--account 000002`, `--account gmail`) and one account runs MANY concurrent
sessions — roughly 20 for Codex. A **session** is a provider execution under
an account. Worktrees and account/session capacity are different resources.

Use **account** or **session** for provider capacity. `goalflight_usage.py`
reports **PROVIDER/ACCOUNT**; do not describe that capacity as worktrees.

Every writable dispatch acquires a **repository-scoped pooled worktree** at
`worktrees/s-N`; legacy `worktrees/<controller-label>/s-N` paths remain
readable during migration. Isolation is not a mode. `--at <ref>` (alias
`--worktree <ref>`) prepares that worktree at a git ref; it is not an opt-in.
Omit `--cwd`. `--cwd` is a lock: an existing managed worktree, the project root
(`--in-place`), or resume's recorded `worker_cwd`. Anything else is refused
and never created. Worktrees are **REUSED**, so the repository pool sustains
the configured number of *concurrent* writers indefinitely. Exhaustion refuses
and names the oldest holders; it never silently falls back to `git worktree add`.

**★ THE WORKTREE COUNT IS NOT A PARALLELISM CAP. Do not treat it as one.**
Wide fan-out is wanted; parallelism is how this tool earns its keep. Prevent
**worktree sprawl**: disk exhaustion and codedb over-indexing scale with checkout
ROOTS, not worker count. Twenty sessions through reused worktrees is healthy;
twenty ad-hoc checkout roots is the problem.

**The failure recurs:** a controller treats the count as a worker cap and
hand-rolls `git worktree add` for concurrency. One repo reached **210 ad-hoc
worktrees of 211, 202GB, and 100% disk**. To add concurrency, raise
`GOALFLIGHT_WORKTREES_PER_REPO` (deprecated alias:
`GOALFLIGHT_WORKTREE_SEATS`) — **never** work around the pool, and never lower
the count to shape provider/account fan-out.

Reclaim with `scripts/goalflight_worktree_gc.py` (report by default, `--apply`
to remove). Its predicate is deliberately four-part — **merged, clean, unowned
by a live dispatch, not checked out** — so do not hand-roll a cheaper one: a
worker that has not yet reached its first commit looks exactly like an
abandoned tree, and "clean and merged" alone will delete live work.
Read-only dispatches use a shared checkout keyed by commit and do not consume
an exclusive writer worktree; writable dispatches remain exclusive by default.

### ★ A dead worker is usually a RESUMABLE worker — check before redispatching

**If a worker stopped to ASK YOU, always resume it; never rebrief.** Quota wall,
`BLOCKED:`, a clarification, or a USER-NEED / `!READY` plan pause: answer and
resume. Redispatch starts a NEW engine session that rereads the corpus and
re-derives ruled-out dead ends, paying again to deliver one sentence. This is
the main way worker tokens get burnt here.

Resume RE-READS `--prompt-file` as authoritative over the worker's own memory,
so do NOT point it at a short answer-only file — that replaces the brief.
**Append your answer to the original brief and resume with that same path.**

```bash
cat >> <the-original-brief>.md <<'EOF'

## Controller answer
<the answer / the decision / what you did about the block>
Continue from where you stopped; everything above still applies.
EOF
python3 <skill-root>/scripts/goalflight_dispatch.py resume <dispatch_id> \
  --prompt-file <the-original-brief>.md
```

Write a fresh brief only when the PREMISE changed (review findings, a redirect,
a corrected policy) or the session is unrecoverable. See
`protocols/dispatch-resume.md`.

A dead worker is not automatically a lost worker: resume when its accumulated context outvalues a clean read (quota death mid-task, partial edits only its author understands), redispatch when the premise moved (fix rounds, steers, reviews — a reviewer must never resume the implementer). See `protocols/dispatch-resume.md`.

**Before deciding, look at the worktree.** Read `worktree_path` from the
dispatch status record and require a nonempty absolute path to an existing
directory before running Git. If it is absent, stop and report that the
dispatch record has no `worktree_path`; do not let Git use the current
directory. Then run
`git -C "$worktree" status --short`.
A throttled worker very often left uncommitted work that is complete or nearly
so. Discarding it is the expensive mistake, and a clean-looking worktree is NOT
proof the worker did nothing: it may simply not have reached its first commit.

- **Never resume and redispatch.** Two workers in one worktree is a known incident shape. If a
  replacement is already queued for that worktree, do not also resume.
Dispatch defaults detached; `--foreground` only for sync scripts/tests. Capacity
refusal is visible and nonzero. `drain` exists only for the pre-existing backlog.
Do not hand-iterate (>~3 edit/test cycles) what a goal-loop should converge.

Controller entry auto-claims without stealing a live different lease. Prefer one persistent `goalflight_messages.py supervise` monitor that owns the stream, backup doorbell pool, and watchdog and multiplexes them into a single stdout feed, re-arming children itself. Do not grep that feed: default is terse. It emits one owned stream/backup/watchdog arm line, then only actionable wakes (new controller-addressed mail, real faults, did-not-arm, child death that needs re-arm, coverage loss such as 4/4 → 0/4). Periodic heartbeat, unchanged coverage, unchanged frontier / `kind=next` repeats, backoff chatter, and healthy child start/stop stay off stdout. A first or changed dispatchable frontier becomes one `kind=next` reminder (ids and short titles), not a keepalive ping; an unchanged frontier is never reprinted. The 15-minute floor is that identity window; the 3600s supervisor interval is a silent peer probe, not a second next emit. `--chatty` restores raw keepalives and frontiers; `--debug` restores per-tick heartbeat and coverage. Set `timeout_ms` to the host maximum. Claude Code caps a monitor at 30 minutes and has no persistent option; on expiry the controller is deaf until it re-arms `supervise`, which renews the lease before arming. If re-arm prints `did-not-arm: an existing supervisor remains live`, the prior supervisor survived; do not start a second one. In the decomposed fallback, only after supervisor absence is proven, arm one generation-bound `goalflight_messages.py follow --project-root "$PWD" --controller-label <label> --lease-nonce <nonce>` through the host's persistent monitor, never shell `&`; then arm two tracked `listen --listener-slots 2 --report-pending` backup doorbells and one separately tracked `listen --watch-follow` watchdog. The watchdog holds its own generation lock, never consumes a delivery slot, reads durable record age, and treats three missed heartbeat intervals as channel death; the backup witnesses a missing watchdog lock, but all-tracked-task death remains unwitnessed. In the decomposed unsupervised path, `listener-dead` and `watchdog-dead` records carry the exact component re-arm command. Under `supervise`, they keep the reason but omit the component action; recovery is a supervisor restart. Persistent coverage is the shared four-component `live/4` fact and is detectable, not reap-proof. On codex, grok, cursor, opencode, or any host without such a monitor, retain the portable pool of four `listen --report-pending` calls; on each ring (exit 0), process reported or authoritative mail, cursor-CAS settled server-known positions, then restore depth. Exit 5 is settled did-not-arm (dead or mismatched lease nonce): do not treat it as a ring and do not re-arm that nonce. Exit 2 is retryable journal unreadability, not a dead nonce. Background fixed-id `goalflight_status.py --wait <ids>` only for an unclaimed join; exit 3 is mail, not completion. Timers cover non-notifiable external state, never worker completion. Full arming and JSON-line contracts: `protocols/controller-mail.md`.
A persistent (unbounded) monitor can also be killed for output volume: a child that falls behind its siblings re-emits the unread backlog every cycle, the host kills the monitor, no `type=stop` is written, and the controller goes deaf the same way. `supervise` caps that re-emission by envelope identity and names the stuck child (`cursor-lag` / `child-backlog`); distinct envelopes still forward, and a `distinct-withheld` record points at `relay --drain` when distinct volume itself is the risk. `goalflight_session_status.py --text` reports wake deafness and a lease past `renew_deadline_at` that still holds non-terminal dispatches (a roll would quarantine them). `supervise` renews that lease on startup before it arms; a watchdog tick does not.
Controller-direct: held context, fully stateable edit, clean Axis 2; plan marks do not waive it.
Routing detail: typed dispatch roles; five-layer prompts; parallel forbid lists; split broad chunks; host tool maps; same-provider review policy. See `protocols/dispatch-routing.md`.
Triggered lanes need pinned context and the execute pre-wave check (`worker-context-package.md`).

Never invent user approval for a gated step.
Dispatch waits for declared readiness. Orchestrator live gate requires supported
capability and ready local state; worker live gate also requires verified
requested transport. Discovery probes use neither network nor model calls and
stay within manifest budget caps.

## Worker Routing

**Permission-pattern warning** (controller-side, when dispatching ACP workers):
**Always use precise patterns** scoped to the chunk's authorized shapes
(e.g. `^./tests/run\.sh$` when the chunk runs the test sweep).
`--permission-allow-tool-title-pattern` fast-paths matching titles only for
the safe subset — hard gates (outside-cwd writes, kind=execute, kind=fetch
without sandbox, write with no in-cwd locations, unknown kinds) always run
first, so a broad `.*` cannot silently authorize destructive ops. OS sandbox
is a defense-in-depth backstop, not a permission-design substitute — pair
`--os-sandbox=read-only` (or `workspace-write` when commits are expected)
with precise patterns. The runner warns at startup when a broad pattern is
paired with sandbox-off. See `scripts/goalflight_acp_run.py` `make_title_allow_policy`.

Default routing by task:

| Task | Default | Fallback 1 | Fallback 2 |
|---|---|---|---|
| Code-writing chunks | `goalflight_dispatch.py` codex worker | Alternate marker-reliable CLI worker (`grok-code`, `moonshot`, or `muse`) with passing write-file probe and subscription login | Host Agent — LAST RESORT only ‡ |
| Research / web search | `goalflight_dispatch.py` `--agent grok-research` (read-only) | controller-direct | - |
| Reviewer dispatches | per `protocols/review-types.md` (Type-1 find/fix; Types 2/3 via bug-sweep) | stakes carve-down: single concern-diverse reviewer for trivial chunks ONLY [RT-004] | Claude Agent only when others unreachable |
| Planning / decompose | code/planning worker | controller-direct | Claude Agent |
| Anticipatory questions | strongest interactive planner | controller-direct | - |
| Analysis / reflection | controller-direct | - | - |
| Voice-sensitive prose | orchestrator judgment per chunk | - | - |

Give a stronger-reasoning host-subagent tier a modest, deliberate judgment-heavy and read-heavy slice: nonzero in sustained runs, but never drain the limited pool; use it to relieve controller context, not to substitute for abundant CLI-worker capacity. Every judgment-bearing host-subagent prompt MUST begin with `protocols/subagent-preamble.md`. Scouts run before critical-path prompts with unverified premises fire; follow `protocols/scout.md`.

‡ **Host Agent as code executor = LAST RESORT, never a co-equal fallback.** Use
only when EVERY CLI worker (codex, grok-code, moonshot, muse) is genuinely unreachable, not slow.
1. Confirm CLI workers are down with doctor/probe.
2. `log()` + record degraded host-Agent fallback and why in RESUME-NOTES.
3. Return to `goalflight_dispatch.py` when a CLI worker recovers.
Read-only review/analysis via Explore/Agent is covered by Hard Invariants.
Extended: `protocols/guidance-extended.md` §worker-routing

Use adapter manifests and doctor probes for current host/model details; do not
hardcode yesterday's model list. Cursor internal models do not need passthrough
unless that chunk explicitly needs the vendor. ACP SDK dispatch uses the managed
`agent-client-protocol==0.10.*` venv unless overridden.

### Hard caps

Capacity checks apply default per-agent caps. Per-machine overrides come from
`$GOALFLIGHT_CAPACITY_CONF` else `~/.goal-flight/capacity.local.json`;
`agent_caps` merge over defaults. Hard caps are placeholders, not laws;
provider budgets may be shared by labels.
`refused_models` is an optional operator policy map from exact model ids to a
suggested replacement (or `null`); matching strips surrounding whitespace and
ignores case. `agent_model_allow` is an optional map from agent family to
case-insensitive model glob patterns; surrounding whitespace is stripped from
agent keys and patterns. These keys are enforced only by dispatchers at this
version or later; upgrade all launch entry points before enabling them. The
`cursor` family key covers `cursor`, `cursor-agent`, and Cursor ACP. An
absent key adds no restriction. Example:

```json
{
  "refused_models": {"gpt-5.6-luna": "gpt-6-luna"},
  "agent_model_allow": {
    "cursor": ["grok-*", "cursor-grok-*", "kimi-k3-*"]
  }
}
```

For this example, `--agent cursor --model grok-4.7-high` is allowed. A Cursor
dispatch with no explicit model, or one outside these patterns, is refused.

### Adaptive walkback

If one provider shows repeated recent rate-limit signatures, re-route next work,
surface status, or reduce effective cap. No autonomous capacity mutation in v1.

### Controller-provider asymmetry

Controller-provider-asymmetry: protect the orchestrator's own provider more
conservatively than worker providers. Worker failures can reroute; orchestrator
failure can strand the user.

Bash-tail recipes live in `protocols/legacy/bash-tail.md`; forking lives in
`protocols/self-delegation.md`; worker-blocking recovery lives in
`protocols/dispatched-worker-recovery.md`.

## Verification and test gates

Before each chunk commit, focused tests must be green; background tests stay
pending until read. `./tests/run.sh` is the repo-wide gate when scope or risk
justifies it. `./scripts/autoreview.sh` is a complementary parallel option, not
the default; gstack `/review` remains default. GOALFLIGHT_AUTOREVIEW=1 is an
optional maintainer tier, not the default review path.

For each Golden Master entry, SKILL.md contains the entry's compressed-form text. Wave 2 scenarios: draft-goal-office-hours, vague-goal-premise-backlog, context-load-order. Build corpus eagerly; it audits source truth. Use primary sources, not precis, for corpus slices. Specialize self-review bullets to project nouns. Check source-truth contradictions before corpus build. Preflight noninteractive workers for MCP approval stalls. No remote dispatch before phase gate is green.

## Worker Markers

Status contract requires heartbeat markers for live workers. Heartbeats are files; wake only on transitions. Stale workers trip on manifest stale-after thresholds. Terminal states are closed manifest values. Worker markers use goalflight dispatch transport sequence grammar.

Workers communicate with one-line markers:
- `STATUS:`
- `STEER-ACK:`
- `RESULT:`
- `USER-NEED:`
- `USER-CONFIRM:`
- `BLOCKED:`
- `FAILED:`
- `COMPLETE:`
- `READY:`

`STATUS:` is progress. `READY:` and `COMPLETE:` are terminal-only, and
`FAILED:` is terminal. `RESULT:` is a completed-work summary that may precede
the final marker; watchers terminalize it only after worker exit or no-growth
idle.

`PERMISSION-OK-PROCEEDED:` is ACP-only. Details live in
`protocols/worker-markers.md`.

## State

### State layers

Use three state layers:
- project: git, tests, docs, queue
- machine: capacity leases, dispatch ledger, cooldowns
- conversation: current decisions, unresolved questions, optional controller-only tactical checklist (ephemeral, dies on compaction; never durable state — that is the queue + RESUME-NOTES)

Repository files are the canonical memory backend.
Memory writeback requires migration lock ownership.
Append friction immediately to `~/.goal-flight/friction/<controller-label>.md`; weekly polls summarize it.

### Status plane and liveness

Use one status plane across transports.
Ledger liveness matches PID plus process identity.
Never `pgrep` for worker liveness; use dispatch/status identity.
Isolate pidfiles per orchestrator session.
Classify ACP failures as upstream, local, or repo.

### Resume and handoff

Remote workers execute; orchestrator remains designated surface.
Propose AGENTS.md changes as diffs only.

On resume or after sleep:

```bash
python3 <skill-root>/scripts/goalflight_status.py
```

Active run + compaction: if already in play, invoke `/goal-flight resume` for fresh `SKILL.md`/`commands/resume.md`, then stay in-skill: dispatch workers, review before commit, one commit/chunk; never default-fallback to inline edits, task pivot, or hand-rolled review.

**Canonical post-compaction reload order:**
1. Read `AGENTS.md` (entry point).
2. `python3 <skill-root>/scripts/goalflight_session_status.py --text` —
   if "no active goal-flight session", stop; you are NOT in a goal-flight run.
3. Read repository `SKILL.md` end-to-end (this file).
4. Find newest RESUME-NOTES:
   `ls -1 docs-private/RESUME-NOTES-*.md | sort | tail -1`
   (canonical: `RESUME-NOTES-<YYYY-MM-DD>[-rev<N>].md`; ISO 8601 date so lexicographic sort is chronological; no topic prefixes).
5. Run store baseline: `python3 scripts/goalflight_status.py` + `python3
   goalflight_task.py list`; if degraded, use the handoff's last store command.
6. Read handoff prose for environment, ideas/decisions, facts, and carriers;
   task tables, dispatch codes, and next lists live in the store.
7. Run status again, then `python3 goalflight_task.py next`; continue the top
   task after compaction or side-mission without waiting for a re-prompt.

## Context Discipline

Read for edits narrowly. Store long artifacts in files and return paths plus summaries.
Prebuild corpus; do not inline landscape per dispatch. Keep worker-context optional when canonical docs fit; triggered lanes are the exception — they REQUIRE a pinned context package (`protocols/worker-context-package.md`).

When in doubt, move deterministic logic into `scripts/goalflight_*.py`; keep the
model responsible for judgment: choosing next action, interpreting findings, and
deciding whether a warning matters.

## Trigger and publish discipline

Git-visible trigger aliases stay out of filenames, manifests, and commit
messages. Push to a remote only after the relevant tests pass and the user has
permitted publish.

## Do Not

- Do not paste long logs, diffs, JSONL streams, or review transcripts.
- Do not treat PID alone as process identity.
- After ~3 edit/test cycles, dispatch. Controller-direct needs held context and no exploration; non-mechanical patches need another reviewer.
- Do not let one goal-flight session consume all machine capacity.
- Do not silently skip review when a provider hits rate or session limits.
- Do not load `/fork` instructions by default.
- Do not substitute print-mode prompts for live behaviour probes or canonical review dispatch.
- Forbidden shell families never enter orchestrator dispatch.
- Auto-approve detection is strict-fail, not advisory.
- Irreversible operations require explicit user gate.
- Secrets stay out of probes, wrappers, and logs.
- Forbidden exec args are rejected in every dispatch surface.
- Risky exec args need explicit justification before use.
- Inline permits use request, decision, and ack files.
- Install actions need user gates and backup paths.
