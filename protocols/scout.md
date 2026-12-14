# Scout Protocol

Pre-dispatch verification for prompts whose factual premises must survive contact
with the current tree. `protocols/premises.md` is the soft ancestor: it captures
validated, open, and corrected premises during planning. This protocol hardens
that practice into an evidence table, a read-only refutation pass, explicit
verdicts, and a dispatch gate.

## Purpose

A prompt review asks whether a brief is well-formed. A scout asks whether the
brief is true.

Critical work needs both. A structurally complete prompt can still name a
deleted symbol, assign behavior to the wrong owner, request work already
present, or promise a test state the current tree cannot produce. Never treat a
review verdict such as `CONVERGED` as verification of tree facts.

The normal flow is:

```text
draft prompt -> premise scout -> fold into v2 -> adversarial prompt review
-> dispatch worker -> normal chunk review
```

Scouting moves tree discovery ahead of the expensive write-mode fire. Its
deliverable is a verified prompt, not an implementation and not a substitute
for chunk review.

Scouting optimizes, in order: output quality first, build wall-clock second,
tokens a distant third. The economic comparison includes
scout-versus-reviewer spend, but the gates are not substitutes: scouts retire
unverified pre-fire premises, adversarial prompt review closes wording
loopholes, and chunk review judges the implementation. Pre-fire findings often
have the better exchange rate because one avoided iterate-review-refire cycle
on a long write-mode loop can exceed the scout cost.

Use the return-per-token knee only to bound optional scout depth after every
armed surface has evidence and a verdict. For each lane, record a recent-pass
window `N` (default `2`), the mean cost of one scout pass, and the lane's mean
bounce cost from the dispatch ledger when available. Stop deepening when
either:

- the last `N` passes over the same armed surface produced zero non-trivial
  findings, where non-trivial means a finding that changes prompt wording,
  scope, ordering, ownership, or verdict; or
- across the last `N` passes, `non-trivial findings / passes × lane bounce
  cost` is less than or equal to the mean cost of another scout pass.

If either cost is unknown, do not widen on an assumed abundance signal: finish
the armed surfaces and at most one clean follow-up pass. More complicated work
may arm more named surfaces, but it uses the same stop conditions. Token
savings are a dividend, never the gate. Skip scouting only where it has
nothing to verify (see the skip rule below).

Scouting compresses the **front** of the funnel: do not dispatch work that is
done, blocked, mis-anchored, or unanswerable. It does nothing for rounds caused
by shallow first fixes; review depth is a separate lever.

Scouting is prompt de-risking: the staleness menu is the risk register, the
premises table is the evidence, and the verdict is an explicit residual-risk
acceptance before the expensive write-mode fire.

## Modes — VERIFY and AUTHOR

The two co-equal scout modes are:

- **VERIFY** — inspect an existing prompt against the current tree, using the
  staleness menu to scope suspect surfaces, then return the requested
  corrections and evidence.
- **AUTHOR** — receive a controller-written stub containing intent plus an
  acceptance sketch, investigate the live tree, and write the complete
  blind-fire-grade worker brief. This spends scout context on prompt authoring
  instead of controller context.

Both modes obey the evidence, transport, verdict, and fold-in contracts below.
AUTHOR is not a shortcut around verification: its finished brief must carry
the same current-tree evidence as a verified prompt.

## The two scout lenses

### 1. Premise and anchor scout

Attack the factual claims that make the draft dispatchable:

- Does each named file, symbol, behavior, fixture, and test state exist as
  claimed on the current tree?
- Does the named owner still own the behavior, or has ownership moved?
- Is the requested work absent, partly present, or already satisfied?
- Are prerequisites landed, or are they only uncommitted work?
- Can the proposed red/green path actually be observed?
- Do non-obvious derivations survive an independent unit and sanity check?

Return the premises table, resolved symbol anchors, empirical evidence where
needed, numbered prompt refinements, and a verdict.

### 2. Adversarial prompt review

Use a read-only reviewer with the persona: "How could a technically compliant
worker satisfy these words while defeating their intent?" Report each loophole
as the permitting sentence followed by the smallest defensive correction.

Classify findings with severity `P0` through `P2` and this taxonomy:

| Class | Question |
|---|---|
| Ambiguity | Can materially different implementations all claim compliance? |
| False-COMPLETE route | Can the worker emit `COMPLETE` without proving the intended outcome? |
| Missing context | Is a necessary invariant, dependency, owner, or decision absent? |
| Silent break | Can the requested change damage an adjacent contract without a required signal? |
| Honest-outcome gap | Does the prompt pressure the worker to manufacture green instead of returning the next truthful blocker or finding? |

The lenses are complementary. Premise scouting checks claims against the tree;
adversarial review checks whether the wording preserves intent.

## Deliverable menu

The controller names which deliverables each scout must produce:

1. **PREMISES table** — falsifiable prompt claims with current-tree evidence.
2. **Resolved anchors** — semantic edit and proof sites with current owners.
3. **Derivations and research** — non-obvious reasoning, units, sanity cases,
   or external constraints already worked through.
4. **FRAMING analysis** — numbered corrections plus the required verdict.
5. **DECISION EXTRACTION** — implicit choices the tree cannot settle, surfaced
   as one-line controller TL;DRs: `This prompt implicitly decides <X>;
   recommend <A> because <cite>.`
6. **BLOCKER/USER-NEED FORECAST** — a dry-walk of the worker's likely command,
   permission, dependency, and interactive-gate path. Give each predicted
   block or question one disposition: `PRE-ANSWER` in the prompt,
   `PRE-PROVISION` before firing, or `QUEUE-TO-OPERATOR` through one batched
   pre-fire ask-questions pass.
7. **Task-scoped context slice** — for an **unpinned** lane whose task needs
   more than standard orientation, record the source path, semantic
   anchor/excerpt, task relevance, and where it belongs in the prompt. The
   slice replaces only generic blanket-reading instructions. It does not
   create or replace a lane package.
8. **Documentation-upkeep sites** — record the registry row, document and
   section, class (`DESCRIPTIVE` or `NORMATIVE`), coupled surface, consumers,
   and required action for every code-coupled document this task invalidates.
9. **Proposed store changes** — any row this scout's findings would close,
   re-scope, re-point, or annotate, listed for controller review as described
   under the fold-in gate. `ACTIONS: NONE` when there are none.

Keep the menu light. VERIFY scouts produce only the controller-scoped subset;
a narrow staleness re-check usually needs one or two. AUTHOR scouts produce
items 1-6 plus each applicable item 7-9; they record `NOT-APPLICABLE` with a
reason for any omitted item. Item 9 is never optional for a backlog AUTHOR
scout: those scouts are the main source of `ALREADY-FIXED` and re-scope
conclusions, so exempting them would exempt the case the rule exists for. Required report metadata, one verdict per
prompt row, and terminal markers remain present regardless of the selected
content deliverables.

Decision routing stays explicit: tree-settleable choices are answered by the
scout; judgment choices become one-line controller TL;DRs; human-only choices
go to ask-questions. Do not let the worker make an implicit architecture or
scope decision by accident.

### Context brokerage and documentation upkeep

Context slices and pinned packages complement one another; neither is an
alternate spelling for the other:

- **Unpinned lane:** item 7 may replace a generic "read the docs" instruction
  with the task-relevant sources and excerpts. Needing a slice alone does not
  trigger a package.
- **Pinned lane:** the package gate still requires the lane brief verbatim,
  quoted ground truth, guard tests, stable paths, and re-read instructions from
  `protocols/worker-context-package.md`. A slice never satisfies or shortens
  that package. A scout may propose a package correction, but the controller
  applies it through the normal build/refresh and package-review process before
  dispatch.

Documentation upkeep is also a closed handoff, not a suggestion. Treat a
missing, header-only, or incomplete registry as unresolved and propose the
smallest idempotent row additions from documents the lane actually cites.
Fold only the rows named by the scout into worker scope:

- `DESCRIPTIVE` prose is patched in the same worker changeset as the coupled
  code, named in acceptance, and checked by the normal chunk review.
- `NORMATIVE` or change-controlled material — specifications, standards,
  contracts, tolerances, or golden values — is not edited automatically. The
  worker attaches a `PROPOSED` diff to the changeset handoff; the controller
  applies it only through the project's decision and review gate.

Workers do not sweep or patch registry rows the scout did not name.

## Ordering — truth before well-formed

Run the lenses sequentially by default:

1. run the premise-and-anchor scout against the draft prompt;
2. fold its verified facts and refinements into a v2 prompt; then
3. run the adversarial well-formedness pass against that folded v2 prompt.

Truth findings frequently invalidate whole prompts. Running both passes in
parallel can spend reviewer tokens polishing text that the premise pass is
about to retire, which is the waste scouting exists to prevent.

Parallel execution is the exception for wall-clock-critical lanes whose
premises are already evidence-backed. If the freshness pass changes a material
fact, repeat the adversarial pass against the folded prompt before dispatch.

## Classifier-safe framing — hard rule

Some provider content classifiers reject adversarial or refutation framing in
write-capable dispatches. Therefore refutation, adversarial, and
null-hypothesis stances belong **only** in read-only scout or review
dispatches.

Do not copy their offensive wording into a write-mode worker prompt.

Before a follow-on write dispatch:

- describe a gap functionally, such as "the receipt does not bind the declared
  subject";
- describe tests as fail-closed regressions that reject unsafe or invalid
  input;
- state the safe success semantics the implementation must preserve; and
- remove attack, forge, poison, or similar imperatives from worker
  instructions.

Keep the evidence and acceptance condition; translate the stance. If a scout is
promoted through the patching exception below, replace its read-only
refutation prompt with a separately authorized, defensively framed write
prompt.

## Canonical read-only scout constraint

Use this block in premise and adversarial scout prompts:

```text
READ-ONLY SCOUT. Edit no project files. Commit nothing. Never stash, checkout,
clean, or discard concurrent work. You may run focused tests or probes that do
not mutate tracked sources, inspect history, and create disposable scratch
outputs. Verify the current tree, including uncommitted work. Return the
complete report inline for controller capture: STATUS, findings, numbered
REFINEMENTS for each named prompt file, one VERDICT from the required enum per
prompt row (one total for a single-prompt scout), and a RESULT one-liner.
```

With a hard read-only transport, the controller persists the inline report in
the named durable location. If the scout must create the report directly,
launch it with an explicitly writable, report-scoped sandbox or worktree and
authorize only that report path. Neither transport authorizes source edits;
those require the separate patching gate below. Scratch output may be
temporary; the report and verdict may not be.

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

## Premises-table contract

Every scout report records:

1. the observed `HEAD`;
2. whether the worktree had relevant uncommitted changes;
3. for each prompt row, its stable ID and draft prompt version or digest;
4. for each prompt row, the exact surfaces included; and
5. for each prompt row, the exact surfaces not swept.

A single-prompt report has one prompt row. A batch report repeats the complete
row contract for every prompt and adds one batch-level cross-prompt section;
the batch itself has no aggregate verdict.

Write suspect premises as falsifiable sub-questions before investigating them.
Every question must permit `NONE + recommendation` when the expected owner,
state, or evidence does not exist. Forced choice manufactures confirmation;
an explicit escape hatch makes absence reportable.

Use this table:

| ID | Falsifiable premise / `NONE` alternative | Current-tree evidence | Classification | Actual fact or owner | Prompt refinement |
|---|---|---|---|---|---|
| P1 | `<claim to disprove; or NONE + recommendation>` | `<path:symbol plus probe/test/history evidence>` | `FRESH` | `<fact>` | `NONE` |

Classification is mandatory for each claimed anchor:

| Classification | Meaning |
|---|---|
| `FRESH` | The symbol exists and still has the claimed behavior and ownership. |
| `MOVED` | The behavior remains, but its path or symbol owner changed; name the current owner. |
| `GONE` | No current owner or applicable behavior exists; state the prompt consequence. |
| `SEMANTIC-DRIFT` | The named path or symbol still exists, but its behavior, responsibility, or contract no longer matches the prompt; name the real owner or current semantics. |

Do not force an unresolved question into one of the four classifications.
Write `NONE` with the missing evidence and recommendation, then choose a
blocking verdict.

### Evidence rules

- Verify the **current tree**, including relevant uncommitted work. A landed
  fact and dirty worktree state are different sequencing facts.
- Record the observed `HEAD`. The value makes later staleness auditable; it
  does not imply a clean tree.
- Anchor by `path:symbol`, test ID, schema key, or other semantic identifier.
  Exact line numbers are supporting navigation only.
- Empirical checks are allowed. Run focused tests, simulations, or probes when
  reading alone cannot settle the premise, while editing nothing except the
  report.
- For non-obvious math or algorithms, attach the derivation from premise
  through algebra, units, and a sanity case.
- A zero-finding report is valid only with an explicit coverage statement and
  a `Surfaces not swept` line.

## Verdicts

Each prompt row uses exactly one verdict. A single-prompt report therefore has
one verdict; a batch report has one verdict per prompt row. Premise and prompt
rows use:

| Verdict | Meaning |
|---|---|
| `DISPATCHABLE-AS-IS` | All material premises and anchors are evidence-backed; no corrective refinement is required. Add only the mandatory `SCOUTED STATE` metadata. |
| `NEEDS-REFINEMENT` | The goal remains valid, but named corrections must be folded into the prompt before dispatch. |
| `PROMPT-INVALID` | The prompt's core goal, ordering, ownership, or proof path is false enough that editing its wording is insufficient; replan or retire it. |

Backlog-verification prompt-author scouts may also use:

| Verdict | Meaning |
|---|---|
| `ALREADY-FIXED` | Current evidence satisfies the backlog row; do not dispatch an implementation worker. |
| `NEEDS-CONTROLLER` | Tree facts are known, but a controller-held scope, ownership, or product decision is required before authoring the worker prompt. |

Do not invent synonyms. Stable enums make queue gates and report mining
reliable.

Compatibility boundary: `NEEDS-REANCHOR` is a binding blocking state from
existing reports and queue entries. Map it to `NEEDS-REFINEMENT` before
fold-in; new scout reports emit `NEEDS-REFINEMENT`, not `NEEDS-REANCHOR`.

An aggressive scout can manufacture a `FALSE-OBSOLETE` verdict. Negative rulings
such as absent, already fixed, gone, or superseded require explicit evidence,
and the controller spot-checks that evidence before closing or re-scoping work.

## THE FOLD-IN GATE

`NEEDS-REFINEMENT` (including mapped `NEEDS-REANCHOR`), `PROMPT-INVALID`, and
`NEEDS-CONTROLLER` block the affected prompt row and chunk. A scout report
beside an unchanged worker prompt is not a completed scout gate. In a batch,
apply this gate independently to every row and fold cross-prompt findings into
each affected row; never let one clean row or a batch-level summary clear
another row.

Before firing the chunk, the controller must:

1. fold each numbered refinement into the named prompt, or record an
   evidence-backed disposition that changes the verdict;
2. add the `SCOUTED STATE` block below;
3. resolve ownership, ordering, and already-satisfied scope in the queue or
   prompt;
4. review every proposed store-change record, spot-check its cited evidence,
   mark it `ACCEPT` or `REJECT`, then apply only the `ACCEPT` records through
   that reviewed proposal — never by ad-hoc edits alongside it; and
5. ensure the resulting write-mode language satisfies the classifier-safe
   framing rule.

`PROMPT-INVALID` requires re-planning and a new scoutable prompt.
`ALREADY-FIXED` closes or re-scopes the backlog row instead of firing it — as a
proposed write the controller executes, never one the scout performs.

Scouting gates **unverified premises**, not the whole wave. Sibling chunks whose
premises are already evidence-backed may fire in parallel with outstanding
scouts.

### Store writes — propose, never mutate

**A scout never mutates the task store. Any store change its findings imply is
listed as a proposal, with evidence, for the controller to review and apply.**
This is a free-standing rule, not a consequence of the read-only constraint
above: that constraint governs project files, and the store often lives outside
the tree, so a scout with store access would otherwise be unconstrained.

The proposal is a plain list of action records — one record per proposed change,
carrying action, evidence, and controller-decision fields — not a script to
execute blind:

```text
ACTIONS <chunk-or-batch> — proposed store changes. Controller applies; scout does not.
<store-verb> <row-id> <argument>
  EVIDENCE: <path:symbol, command + observed output, or commit>
  ACCEPT | REJECT   <- controller marks each line before applying
```

Use the store's own command vocabulary so the controller can apply a line
without translating it. Accept and reject line by line: rejecting one line never
invalidates the others.

Why it is worth the extra step: a scout verdict is an **inference**, and the
store is where a wrong inference is silent. `ALREADY-FIXED` on a row that was
only partially satisfied closes live work with no diff to notice and no failing
test to catch it.

Scope, stated once and used everywhere it is referenced: **any row this scout's
findings would close, re-scope, re-point, or annotate.** A scout with no such
findings writes `ACTIONS: NONE` — omission is not the same as nothing to do.

Transport follows the report. Under a hard read-only dispatch, return the
proposal inline with the report and let the controller persist it. Under a
report-only writable dispatch, include it in the named report. Write a separate
`ACTIONS` file only when that exact path is explicitly authorized.

A batch scout emits one proposal covering every row it swept, grouped by row;
each group contains proposed changes or `ACTIONS <row-id>: NONE`.

If two scouts propose changes to the same row, the controller re-verifies
current store and tree state before applying either, and applies at most one.

## `SCOUTED STATE` fold-in

Put verified facts in the follow-on prompt. Do not merely link the report.

```text
SCOUTED STATE (verified <YYYY-MM-DD> at <observed-HEAD>; relevant uncommitted
work: <none | summary>)
Trust these facts; re-locate approximate line hints before editing.

- ~<line-hint> <path>:<symbol> — <FRESH | MOVED | GONE | SEMANTIC-DRIFT>:
  <current fact and ownership>.
- Already satisfied: <fact the worker must report as an already-satisfied
  finding, not silently rebuild or omit>.
- Required sequencing/context: <landed prerequisite or dependency fact>.
- Empirical evidence: <focused command/test and observed result>.
- Surfaces not swept: <explicit list or NONE>.
```

The tilde marks a line number as approximate. The fact and semantic anchor are
authoritative; the worker must re-locate the line. Fold facts, not stale line
coordinates.

When scouting removes apparent work, the follow-on prompt must say how to
report it: already-satisfied work is a finding, not silence and not permission
to rebuild parallel machinery.

## When to scout

Scout before firing prompts in:

- critical-path or reliability-critical chains;
- security- or credential-adjacent work;
- lanes with spec-resident invariants or costly shared seams;
- work where a failed dispatch consumes scarce capacity or blocks dependents;
  and
- prompts built over old, recently churned, or explicitly doubtful anchors.

Aim at doubt. Name why each surface is suspect: recent edits, age, ownership
change, a prior contradiction, or an unproved test state. Broadly checking
everything produces low-value confirmation rows and can still miss the actual
uncertainty.

The skip rule. Skip scouting only for trivial mechanical work whose premises
are already obvious from fresh evidence — where a scout would have nothing to
verify. Do not skip on token arithmetic: quality is the objective, and the
expensive failure is the wrong build, not the scout.

## Staleness menu

Staleness is a menu, not a mandate. The controller arms two to four of these
lines per scout:

1. **PACKAGE+PINS** — confirm every referenced task or work-item ID exists in
   the store as resolved from the worker cwd, and every cited path,
   specification section, fixture, and pinned hash exists on the current tree;
   recompute each pin. This is the cheapest check, and if the package is
   missing every other verdict is unfounded. The ID probe is hygiene;
   systematic enforcement belongs to store-integrity tooling.
2. **WORK-STATE+PREMISE** — classify the work as absent, `PARTLY present` /
   `HALF-done` with the residual re-scoped, already satisfied, or fixed by a
   `DIFFERENT` mechanism / `SUPERSEDED` by another fix, with
   duplicate-mechanism risk; first verify that the described defect is real.
   "a cited file or symbol that does not exist at HEAD is NOT automatically
   already-fixed; check other branches and work-in-progress before ruling".
3. **ANCHORS+OWNERSHIP** — relocate by `path:symbol`; classify `FRESH`, `MOVED`,
   `GONE`, or `SEMANTIC-DRIFT`; name the current owner and, for waves, map
   parallel-lane ownership into review briefs. Drift rarely blocks because
   workers silently re-anchor, so force this check rather than inferring it
   from silence.
4. **CAN IT RUN AND LAND** — under the worker sandbox, confirm the gate command
   executes, the designed-RED condition fires, clean-base status is known,
   prerequisites are `LANDED` rather than work-in-progress, and the true edit
   surface stays inside the scope fence. Surface any needed ruling; do not
   dispatch.

Preliminary fire-time measurements put dependency/ordering and
acceptance-surface leaks first, followed by work-state and environment/context
failures. Tree-anchor checks remain cheap and first at scout time because
scouting catches them before fire: this ordering measures what leaks past
scouting, not intrinsic rot rates. Tighten it as evidence accumulates.
AUTHOR-mode economics and the one-shot outcome effect remain
measurement-pending.

Repeated re-fires of an already-diagnosed block belong to blocked-reason lookup
at the dispatch gate, not scouting; see `protocols/dispatch-routing.md`.

### Authored stamp and advisory signals

New prompts carry this header:

```text
AUTHORED STATE
- Authored at: <ISO-8601 timestamp>
- Observed HEAD: <commit>
- Referenced surfaces: <paths, symbols, decisions, or store rows>
```

A deterministic preflight may use prompt age, commits touching referenced
paths, decision-document deltas, and linked store-task audit entries to suggest
which staleness surfaces to arm. File modification time is a fallback only;
copies and checkouts can falsify it. These signals are **advisory focus
indications, never dispatch gates**. Signal tooling ships separately from this
protocol.

## Scout ahead — pipeline and focus anchor

During worker or review wait windows, dispatch scouts for the next queued
prompts. Scouting the near frontier overlaps verification with build time, so
the opening gate need not add critical-path latency.

This forward pass also keeps the controller anchored: selecting the next scout
requires re-reading the upcoming program plan and queue frontier instead of
drifting into an unrelated side mission. Scout only the near frontier, where
findings are likely to remain fresh, and apply the re-scout rule below whenever
the tree moves under an unfired prompt.

### Re-scout on tree motion

A scouted but unfired prompt must be re-scouted when the tree moves under it.
Tree motion includes changes after the observed `HEAD` to a named anchor,
dependency, invariant, guard test, or relevant uncommitted prerequisite.
Unrelated commits do not invalidate the report; record why they are unrelated.

## Scaling

For one critical prompt, run the premise-and-anchor lens, fold its findings,
then run the adversarial lens against the folded prompt before dispatch.

For a campaign wave with shared invariants, run:

1. a premise-and-anchor pass over each prompt;
2. an adversarial prompt-review pass; and
3. a cross-prompt contradiction check for conflicting ownership, dependency
   order, edit surfaces, invariants, and completion claims.

Save the reports side by side in one durable review or lane-research
directory. Cross-check adjacent reports before folding them into the wave.

### Batching — amortize scout sessions along shared surfaces

Each scout session pays a fixed cost: boot, orientation, and tree
familiarization on the lane's surfaces. Batch to amortize it, along exactly
the axes where knowledge is shared:

- **The batch unit is a shared surface, never a count.** One scout covers all
  the prompts in a lane, wave, or subsystem — read once, verify many — and
  emits one complete row and exactly one verdict for every prompt, plus one
  batch-level cross-prompt contradiction section. The one-verdict rule applies
  per row, not per batch report; the batch has no aggregate verdict.
  Contradictions live *between* prompts and are invisible to a single-prompt
  scout. Fold and gate every row independently. Do not batch across unrelated
  subsystems: breadth dilutes depth and produces echo rows.
- **Prompt chains get two tiers with different rot rates.** At decomposition
  time, one chain-contract scout covers the whole set: dependency order,
  interface handoffs between chunks, ownership boundaries, and
  decision conformance — findings that rot slowly. During execution, rolling
  just-in-time freshness checks (light VERIFY passes on the next one or two
  chunks while the current chunk builds) cover the fast-rotting surfaces:
  anchors, pins, and work-state. A long chain costs one heavy session plus a
  few light ones instead of one heavy session per chunk.
- **AUTHOR batches only tightly-coupled pairs; VERIFY batches widely.** A
  scout authoring two briefs in one session gives the second less depth, so
  reserve AUTHOR batching for prompts that share an interface seam — where
  co-authoring also prevents the inter-brief interface drift that two
  parallel authors would create.

### Invocation sites

- `commands/decompose-plan.md` invokes the chain-contract batch after the full
  chunk set is drafted and before decomposition review or approval. It checks
  whole-set ordering, interfaces, ownership, and decision conformance, then
  applies the per-row fold-in gate.
- `commands/execute.md` invokes rolling just-in-time VERIFY passes for the near
  frontier, uses the scout-ahead loop during current worker or review waits,
  and applies the tree-motion freshness check immediately before dispatch.

These are mandatory stage hooks for their named risk signals, not blanket
scouts over unrelated surfaces.

## Routing and capacity

Give a stronger-reasoning host-subagent tier a modest, deliberate scout slice
by default: nonzero in sustained runs, but never drain the limited pool. Use
the slice for read-heavy critical-lane scouting, prompt review, and an
occasional concern-diverse lens. It relieves controller context; it does not
replace abundant CLI-worker capacity.

Route the scout from a different provider reservoir than the follow-on worker.
Premise verification has no value if it consumes the same constrained account and
both jobs fail together. Keep campaign fan-out within current capacity limits.

Every judgment-bearing host-subagent scout begins with
`protocols/subagent-preamble.md`, followed by the lane's north star, the draft
prompt, and any required context package.

Provider pools are not fungible. An abundant research pool may widen the
default menu, batch, or empirical-check set inside the armed surfaces, but the
same zero-finding and marginal-catch stop conditions above bound that breadth.
Pool state chooses routing and the initial optional depth; it never overrides
the stop. When pool state or cost evidence is unknown, use the bounded
unknown-state default rather than assuming abundance.

### Tier-calibrated brief detail

Calibrate procedural detail to the executing model tier. Frontier-tier workers
get goals, constraints, evidence, and output contracts; the method remains
theirs. Lower tiers get explicit procedures and worked steps.

Safety and process invariants are never tier-gated. Read-only defaults, no
commits, credential hygiene, and escalate-do-not-workaround are contracts, not
capability scaffolds.

## Read-only default and patching exception

Scouts are read-only by default. A hard read-only dispatch returns its complete
report inline for controller capture. Direct report creation requires an
explicitly writable, report-scoped dispatch; that permission covers only the
named report.

A scout may patch only when all of these gates are explicit:

1. the verified fix is small and obvious;
2. the controller authorizes exact write scope;
3. the task is re-dispatched or re-framed as write-mode under the
   classifier-safe rule;
4. the scout stages but does not commit; and
5. the patch enters the same focused-test and independent-review gate as any
   implementation chunk.

Scouting never bypasses review. If any gate is absent, report the patch plan
and leave the tree unchanged.

## Specialized forms

### AUTHOR backlog form

Use this form for stale or mined backlogs. A store row is a lead, not ground
truth. Starting from the controller's intent and acceptance stub, verify each
row live, choose a backlog-verification verdict, then author the full follow-on
worker prompt to the mandated, tier-calibrated template. Return a manifest with
`id`, `verdict`, `evidence`, and `prompt path`, plus deliverable 9 for every row
within the store-change scope defined under the fold-in gate. Verifying rows
live is exactly what makes this form the largest source of store changes; it
proposes them and never applies them.

### Design-first promotion

When a scout's DECISION EXTRACTION surfaces implicit architecture or shape
choices the tree cannot settle, do not fold answers into the prompt and fire —
promote the chunk to a **checkpointed dispatch** (see
`protocols/dispatch-routing.md` §Checkpointed dispatches): the worker's first
deliverable is the design + contract, the controller approves or steers before
any build, and revisions prefer session resume where the transport supports
it — otherwise a fresh dispatch with the design artifact folded in.
Scouting establishes that the premises are true; the design checkpoint is for
chunks whose shape is still open once they are.

### Recon or dossier scout

Use this form before a design fork: build an option dossier with feasibility,
constraints, tradeoffs, and missing evidence for each option. It is
decision-support, not premise refutation, so do not impose the adversarial or
null-hypothesis stance. Mark which facts are observed and which choices still
belong to the controller or operator.

## Ask-questions boundary

Use a scout for premises the tree, tests, history, or local evidence can
settle. Use ask-questions only for ambiguity that requires human intent,
authority, credentials, or a product decision.

Do not route tree-settleable questions to the operator. A scout that reaches a
true human boundary reports the evidence and the smallest remaining question;
it does not invent a workaround.

## Durable reports

Store scout briefs and reports in the lane's durable private research
directory, for example:

```text
docs-private/research/<lane>/BRIEF-<chunk>-SCOUT.md
docs-private/research/<lane>/SCOUT-REPORT-<chunk>.md
docs-private/research/<lane>/ACTIONS-<chunk>.txt
```

The `ACTIONS` path applies only where a separate proposal file was authorized;
otherwise the proposal lives inside the report. Either way, retain it after the
controller applies it, as the record of which rows moved and on what evidence.

Never leave the only verdict or refinement list in a temporary directory,
terminal transcript, task pane, or chat message. Queue state may reference the
report, but the fold-in gate still requires the verified facts in the worker
prompt.
