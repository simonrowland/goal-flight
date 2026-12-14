# Codex `/goal` mode prompt template

Render this template into a file, then dispatch via:

```bash
codex exec \
  --skip-git-repo-check \
  --sandbox workspace-write \
  -c approval_policy=never \
  -c features.plugins=false \
  -C <ABSOLUTE_WORKSPACE_PATH> \
  - < /tmp/goal-flight-goal-<slug>-<iso>.md \
  > /tmp/goal-flight-goal-<slug>-<iso>.tail.txt 2>&1 &
PID=$!
```

`features.goals = true` must be set in `~/.codex/config.toml` (or `codex features enable goals`). The prompt shape itself — Objective + Workspace + Rules + Acceptance + Final response — is what activates the goal-mode loop non-interactively; codex inspects the prompt at session start and treats it as a long-running thread-attached goal when the structure is present and the feature flag is on.

**Flags explanation**:
- `--skip-git-repo-check` — codex refuses non-interactive runs in non-git directories by default. `[goal-mode]` chunks under `<repo>/.claude/worktrees/` ARE git repos and don't need this flag; chunks dispatched into `/tmp/` or other non-git workspaces do.
- `--sandbox workspace-write -c approval_policy=never` — autonomous goal-mode dispatch needs to edit files without interactive human approval. `--sandbox workspace-write` permits edits within `-C <workdir>`; `-c approval_policy=never` stops codex prompting on each action. Without write permission codex emits `patch rejected: writing is blocked by read-only sandbox` on the first edit and the chunk fails with `!BLOCKED:` (empirically verified 2026-05-17: a goal prompt that can write completes the edit → pytest → green loop in ~92 seconds; a read-only sandbox emits `!BLOCKED:` after pytest and the patch attempt). **Do NOT use `--dangerously-bypass-approvals-and-sandbox`**: it removes the sandbox entirely (codex could edit anywhere and run arbitrary shell) AND it is rejected by some controllers' auto-mode safety classifiers, so the dispatch never starts. `workspace-write` is both safer and classifier-safe. **The safety story still depends on `-C <workdir>`** pointing at an isolated tree: when `<workdir>` is a sibling worktree under `.claude/worktrees/<slug>/` (i.e., `--parallel` mode), the worktree boundary plus the per-chunk verify-diff catches scope leaks before cherry-pick to main. When `<workdir>` is the controller cwd (sequential mode against the main worktree), `workspace-write` still bounds writes to that tree and the verify-diff step remains the fence; sequential mode against a repo with uncommitted unrelated work is still risky, so prefer parallel-isolate.

**No `timeout 300` wrapper** — `/goal` mode is designed for multi-hour autonomous runs. The controller monitors the tail file for the "Final response" block specified at the bottom of the prompt; the dispatch is complete when that block appears with the agreed schema. Watchdog inactivity thresholds from `SKILL.md` §Codex reliability do NOT apply (long pauses during plan/act/test/review-to-convergence cycles are expected).

---

## Prompt skeleton

Substitute `{{PLACEHOLDERS}}` and remove this header before rendering to the dispatch file.

```
Start a goal:

Objective:
{{ONE_LINE_OBJECTIVE — what done looks like, in measurable terms}}

Workspace:
{{ABSOLUTE_WORKSPACE_PATH}}

Rules:
- Use the current workspace; do not create a branch or worktree unless explicitly listed below.
- {{RULE_DOC_BOUNDARY — e.g., keep diagnostics under docs-private/}}
- {{RULE_DATA_PROVENANCE — e.g., do not use <X> as internal anchors}}
- {{RULE_EDIT_SCOPE — e.g., do not edit code unless needed for diagnostic tables/plots}}
- {{RULE_VALIDATION — e.g., validate facts before downstream claims}}
- Only run safe read/diagnostic commands unless explicitly authorized to edit.
- **Sandbox denials are controller deferrals, not worker failures.** Run every
  permitted step. For each denied step, report the command, required capability,
  and exact denial; never edit a test or weaken the sandbox to get past it.
  Denied validation does not block completion. Emit `!BLOCKED:` only when a
  denial prevents the work itself; otherwise finish and let the controller
  complete denied review/full-gate steps before commit.
- **Emit marker lines** when you hit ambiguous points, need user input, or finish. One marker per line in your output. New emissions use the `!` prefix; parsers still accept every unprefixed form from deployed or older workers. Vocabulary (see goal-flight SKILL.md §Worker message passing): `!STATUS: <update>` (informational), `!RESULT: <key>=<value>` (structured output), `!USER-NEED: <question>` (you can't decide without user input — stop and emit this; the controller will relay), `!USER-CONFIRM: <action> [Y/N]` (irreversible op needs authorization), `!BLOCKED: <reason>` (unrecoverable), `!COMPLETE: <summary>` (task done). Emit a `!STATUS:` line at least every ~8 minutes and before any long step; work incrementally so the controller sees live progress. The controller relays `!USER-NEED:` / `!USER-CONFIRM:` to its conversational surface. Reserve them for the narrow cases below: `!USER-NEED:` and `!BLOCKED:` end the turn; unattended `!USER-CONFIRM:` is routed without discarding the partial turn, but its free prose has no tool-call id, kind, or canonical targets. A correlated `yes` records consent and keeps its audit fields, but it does not unlock any non-read permission on this ACP connection; status remains `guarded_action_authorized=false` and the worker receives `recorded-yes-not-authorized`. Use inline permission mode or a new explicitly authorized dispatch for that action. Ordinary ambiguity is still resolved by deciding and recording the assumption, not by asking.
- **Design checkpoint — ONLY when this brief asks for one.** This applies **only** if the brief above is tagged `[design-checkpoint]` (or sets `plan_first: true`) — normally a CP/H-class chunk. **If the brief carries no such tag, skip this bullet entirely and build.** When it does apply, your FIRST deliverable is the design, not the code: write interfaces, invariants, acceptance checks and the test names you intend to the lane's research directory, then emit `!USER-NEED: design ready for approval at <path>; session <resume-id>; log <path>` and STOP. Include the resume handle — `!USER-NEED:` ends the run, so without it the controller must re-dispatch from scratch and re-pay the orientation this checkpoint exists to save. This is the ONE case where `!USER-NEED:` is correct for a design question, and it is an ordered exception to the unattended-dispatch contract below, which otherwise forbids asking about design preferences: it applies because the brief asked for it, not because you are unsure. **If you are unsure whether some choice is right and the brief is not tagged, decide, record the assumption, and keep going** — do not checkpoint on your own initiative, because nobody may be watching to approve it.
- **End-of-convergence-attempt self-review.** When you think the goal is met (runnable FOCUSED test gates green and acceptance criteria satisfied), DO NOT yet emit `Goal complete: true`. First run the 7-category adversarial self-review from `prompts/executor-self-review.md` (INVARIANT GAP / SCOPE LEAK / MUTATION PURITY / BEHAVIOR DRIFT / DEAD CODE / CONTRACT LEAK / INTEGRITY), specialized to this chunk's project nouns and grep patterns, plus the universal null-hypothesis floor: state the null hypothesis (this change did NOT achieve its purpose / is a no-op / introduced a regression), actively try to CONFIRM it, and hand off only when observed before/after evidence REJECTS it. Severity-rank findings P0/P1/P2/P3. **Any P0 or P1 is a continue-iterating signal** — fix it in-loop (which becomes another plan/act/test cycle) and re-run the self-review pass. Emit `Goal complete: true` only when every required work step ran, the self-review pass yields no P0/P1 and the null hypothesis is rejected by evidence, OR when every flagged P0/P1 was resolved in-loop with runnable gates green and the null hypothesis rejected. Report sandbox-denied validation separately; it does not prevent completion. **Cadence**: ONE self-review pass per "I think I'm done" attempt — NOT after every micro-step. Typical: 1-3 passes total per chunk.

Acceptance criteria:
- {{ACCEPT_INSPECT — what to inspect/read first, by file path}}
- {{ACCEPT_COMPARE — what to compare against; observed vs latent/expected}}
- {{ACCEPT_SEPARATE — distinguish observed facts, deconvolution, priors, plotting choices, downstream implications}}
- {{ACCEPT_RECOMMEND — concrete recommendation + sensitivity/stress alternatives}}
- {{ACCEPT_WRITE — write memo/output to <docs-private/...md>}}
- {{ACCEPT_TEST_GATE — any runnable test that must stay green, denied check that must be reported, or artifact that must be produced}}
- {{ACCEPT_SELF_REVIEW_CLEAN — final 7-category adversarial self-review (per prompts/executor-self-review.md, specialized to this chunk's nouns/files) plus the universal null-hypothesis floor shows no P0/P1 findings and rejects the null with observed evidence, OR every flagged P0/P1 was resolved in-loop with runnable gates green, denied checks recorded, and the null still rejected. The controller never sees a non-converged result.}}

Test gates (run what the sandbox permits; runnable checks stay green; report denied checks):
- {{TEST_GATE_1 — e.g., pytest tests/test_invariants.py stays green}}
- {{TEST_GATE_2 — e.g., grep -c "forbidden_pattern" returns 0 in <paths>}}

Unattended-dispatch contract (read this before your first tool call):
- **Do NOT ask the controller ordinary judgement questions mid-run.** This is
  an unattended dispatch: nobody is continuously watching the stream. The
  harness routes a genuine `!USER-CONFIRM:` question and preserves your partial
  turn, but authorization may not arrive promptly.
- Where this brief leaves a judgement open, **make the call, state the
  assumption you made, and continue.** A defensible decision with its
  reasoning recorded is worth far more than a question nobody can answer.
- `!USER-NEED:` / `!USER-CONFIRM:` are for the cases where proceeding would be
  genuinely unsafe or would destroy work — an irreversible action you were not
  authorized to take, or a contradiction that makes the brief impossible. They
  are not for preferences, tie-breaks, or "which of these two reasonable
  designs did you want".
- After `!USER-CONFIRM:`, **do not take the guarded action through ordinary ACP
  auto permissions**, even after a correlated `yes`. The answer records consent
  for audit but cannot identify the later tool call, so non-read permissions
  stay closed for the remainder of this ACP connection. Use inline permission
  mode or a new explicitly authorized dispatch for that action. A steer ACK,
  unrelated steer, mailbox read, timeout, or silence is not approval. Continue
  independent safe read-only work while the question is outstanding. At the
  unattended deadline the harness reconciles a correlated affirmative whose
  durable arrival stamp met the cutoff; without one it answers `no`. Waiting
  alone does not kill the turn, but normal silence/wedge limits resume after
  settlement. Respect a denial and finish whatever safe deliverable remains.
- If the ENVIRONMENT prevents the work itself (a refused sandbox operation, a
  missing tool), emit `!BLOCKED:` with the exact refusal — not a question.
  Denied validation is reported and deferred, not escalated as `!BLOCKED:`.

Gate discipline (token economy — these are standing rules, not suggestions):
- **Run FOCUSED suites only** — the test files named in your gates above, plus
  any test you add or touch. Do NOT run the project's full test gate in your
  loop: it costs minutes of output read back into your context per iteration,
  and your sandboxed run is not authoritative anyway (sandbox restrictions can
  skip tests your run then silently omits). The controller re-runs the full
  gate at landing; that run is the verdict.
- In your final response, BEFORE the terminal marker, report the literal line
  `!RESULT: gate=deferred-to-controller` plus the focused-suite results you did
  run. This is a status record, not a success claim — never claim full-gate
  green. Your terminal marker stays per the marker vocabulary (`!COMPLETE:` for
  a finished chunk; the `!USER-NEED:` landing-checkpoint form only when this
  brief orders a landing checkpoint).
- If the chunk genuinely requires a broader run (e.g., a conftest/harness
  change), wrap it: `python3 <skill-root>/scripts/goalflight_gate.py -- <cmd>`
  — full output goes to a log file; read the summary lines only.
- **Navigation**: prefer `codedb_search` / `codedb_symbol` / `codedb_outline`
  (MCP, already indexed) over `grep`/`find` sweeps and whole-file reads for
  locating code. Read narrowly, only what you are about to edit.
- **No internal independent review fleets.** Your end-of-attempt self-review
  (below) stays, uncapped. Do NOT spawn or simulate independent review passes.
  For security/credential-class chunks, add in-context security lenses; the
  controller dispatches extra independent review after handoff.

If a review tool or required artifact is blocked or unavailable:
- {{BLOCKER_PROTOCOL — e.g., write a NEEDS-RESOLUTION note to docs-private/<topic>-blockers.md, surface in Final response, do NOT attempt to bypass the gate}}

Edit policy:
- {{EDIT_POLICY — one of: review-only (do NOT edit any code), diagnostic-only (edit only docs-private/*, no simulator/* writes), full (edit per ACCEPTANCE)}}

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

Final response (must include all of the following, in this order):
- Memo path: <path to the written memo>
- Key conclusion: <one paragraph>
- Commands run: <bulleted list>
- Dirty files: <`git status --short` style listing, or "clean" if no edits>
- Blockers: <bulleted list, or "none">
- Self-review status: <clean | resolved-in-loop with N P0/P1 findings fixed during iteration> — must be one of these two for `Goal complete: true`
- Goal complete: <true | false; explain if false>
```

---

## Notes for the controller composing this prompt

- **Length is OK** — `/goal` mode is meant to consume substantial briefing. The 4 KB CLI argument concern that motivated file-based dispatch elsewhere is doubly relevant here; passing via `<` stdin redirection sidesteps it.
- **No pre-pasted file contents** — same verification-first principle as `prompts/dispatch-wrapper.md`. Point at files (e.g. `docs-private/binding-spec.md` + the relevant source paths), don't paste their contents. The goal-mode agent has Read + Grep + Bash and the multi-hour budget to use them.
- **Acceptance criteria should be testable.** "Recommend central grid" is OK because the Final response schema demands a concrete answer. "Understand the system" is not OK — there's no completion signal.
- **Edit policy is load-bearing.** Goal-mode runs for hours; if you don't pin the edit scope, the agent may make changes you didn't authorize. `review-only` and `diagnostic-only` are the safe defaults; `full` is for chunks the goal-queue tags as code-writing.
- **Blocker protocol matters** — without it, goal-mode may loop on a wedged review tool indefinitely, eating tokens until budget exhaustion. Tell it to surface and stop.
- **Final response schema must be unambiguous.** The controller polls the tail file for that schema's appearance to detect completion. If the schema is fuzzy, you'll get false-positive-completes or miss the real one.
- **Self-review cadence is end-of-attempt, not per-step.** The 7-category pass runs ONCE per "I think I'm done" attempt, not after every plan/act/test cycle. Cost per pass: ~30s of worker thinking + a structured report block. Catches obvious P0/P1s in-loop so the controller doesn't have to dispatch a separate reviewer for each chunk; the milestone external review flight (codex + grok via gstack `/review`) remains the heavier per-K-commits gate.
