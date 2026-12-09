# Controller mail

One shared journal authority with JSONL carrier projection, not a private markdown drop.

## Claim the controller lease

Goal Flight controller entry points and compaction resume auto-claim a lease using the
canonical project root. The claim is role-aware: listeners, drainers, mirrors, and
dashboard children never claim or renew. `supervise` renews the lease when it
starts, before it arms; a watchdog tick does not. A live different generation
is never stolen; `label in use` is visible and requires an explicit succession choice.

Inspect or establish identity directly when needed:

```bash
python3 <skill-root>/scripts/goalflight_session_status.py \
  --controller-startup --controller-pid-from-ancestry --project-root "$PWD"
python3 <skill-root>/scripts/goalflight_session_status.py \
  --list-controllers --project-root "$PWD"
```

Carry the returned controller label and `session.lease_nonce` (as
`GOALFLIGHT_CONTROLLER_SESSION_ID` or an explicit `--controller-session-id` on later
entry calls). The lease is keyed by canonical project, label, and nonce; ancestry
without the nonce cannot renew it. `supervise` renews the lease on startup,
before it arms; a watchdog tick does not.

## Claude Code native session messaging

Claude Code `ListAgents` / `SendMessage` is allowed between Claude Code
sessions. It does not need a controller lease. Limits:

- it does not reach grokbot controllers (battery-control, sample-project-empirical);
  use the goal-flight bus for those;
- it addresses sessions by current title, which drifts, not by controller label;
- it leaves no goal-flight bus record (no dispatch id, journal row, cursor, or
  read-back), so trouble tickets and poll replies still go on the bus;
- a native message lands in the recipient's conversation directly, so it is
  closer to an interruption than a bus message delivered at a wake.

## Peek

`relay` is peek-only. It never advances a cursor or acknowledges an item.

```bash
# one FROM/subject headline per journal-pending assignment
python3 <skill-root>/scripts/goalflight_messages.py relay --new
# full pending envelopes
python3 <skill-root>/scripts/goalflight_messages.py relay --new --bodies
# one carrier thread for diagnostics; also read-only
python3 <skill-root>/scripts/goalflight_messages.py read --dispatch-id <id> --last 4 --json
```

Do not hand-parse JSONL or look for `.read-cursor.json` / `.ack-cursor.json`; those
surfaces do not exist. The journal cursor is the sole delivery position.

`relay --drain` is the explicit composed read-receipt path. It prints one bounded
`[type] stream seq=N — payload head` line for every item before the terse cursor
receipt; `--json` carries those same receipted envelopes in `items`. Signal
(`merge-request`, `patch`, `finding`, `controller-question`, `user_need`,
`blocked`) sorts first; worker-terminal notices whose only content is a state
change sort last. Nothing that arrived is hidden, and the drained count still
matches the snapshot. Use it only when reading those headlines settles the work.
If an item needs its body or any other processing, peek first (`relay --new`
keeps arrival order) and run the emitted exact `advance` command only after
that processing finishes. Receipt means settled, not merely observed.

In JSON drain output, `items` and `drained` cover only the committed prefix.
`stuck` lists unreadable carrier assignments with their identity and reason;
`pending_behind_stuck` lists later assignments on streams whose prefix is
blocked. These fields are additive, so older readers can ignore them. A listen
that finds a stuck carrier emits the existing `kind: event` record with
`payload.type: listener-fault`, including dispatch/stream identity, sequence,
and reason; supervise forwards that diagnostic to the controller feed. The
listener stays armed and retries on a bounded poll until the carrier or journal
cursor changes, rather than exiting into a supervisor re-arm loop.

A worker-terminal item's headline is the worker's own `COMPLETE` / `BLOCKED`
marker text when one was harvested — including when the watcher called the run
`idle_timeout`. The state string is the fallback, not the default.

## Send

Controller mail requires an addressee. Unaddressed posts fail closed and do not
record an envelope — including an omitted `--to-controller` and an empty
`addressee: {}`. `advisory` (and aliases such as `note`, `defect-notice`,
`qa-bug`, `controller-note`) cannot carry a controller addressee; use
`controller-notice`. Worker dispatch types (`result`, `blocked`, `ack`) stay
keyed by `--dispatch-id` and do not need `--to-controller`.

```bash
python3 <skill-root>/scripts/goalflight_messages.py post \
  --dispatch-id <topic-slug> --type controller-notice \
  --to-controller <label> --subject '<one scannable line>' \
  --text '<body>'
```

`--text` is for short strings. Bodies with quotes, backticks, or `$()` go in
`--text-file`, not argv: a double-quoted `--text "..."` is shell-substituted
before Python runs, and English apostrophes break single quotes. `--text` and
`--text-file` are mutually exclusive; so are `--payload` and `--text-file`.

```bash
python3 <skill-root>/scripts/goalflight_messages.py post \
  --dispatch-id ID --type controller-notice --to-controller LABEL \
  --subject '...' --text-file /dev/stdin <<'EOF'
body with `backticks` and apostrophes
EOF
```

`--text-file -` is the same stdin reader. Short bodies may still use `--text`.

`--to-controller` uses a durable label. `--controller-project-root` defaults to the
current canonical git project and is needed only for explicit cross-project mail.
Passing `--controller-project-root` without `--to-controller` does not address
mail. A send that reaches nobody is not success: the CLI exits non-zero and
`controller_delivery.status` is the machine-readable miss (`controller_addressee_unresolved`,
`controller_addressee_other_project`, or `controller_registry_unknown`). When the
label is registered in another project, that error names `--controller-project-root`
with that path. An unreadable or unresolvable registry is UNKNOWN and does not record a
reached-nobody delivery. Every non-zero `--to-controller` exit emits that object on
stdout (a usage refusal is `controller_post_usage` and is not a miss).
Producers record the journal assignment before projecting the JSONL carrier; retry
heals an unprojected assignment rather than creating a second store.

Every controller-transport post is attributed: the sender's declared controller
label is stamped into `source.controller_label` at the shared admit path
(`post_message`) and at producers that bypass it, or the explicit sentinel
`UNKNOWN` when no identity can be established — including a leftover
`GOALFLIGHT_DISPATCH_ID`, a bash-tool shell that dropped the session
variables, or a PID-only environment. A pid or git directory name is never
a sender. Relay renders a real label as the `from` party even when an
informative adapter is also present (adapter is a host/tool name shared by
many controllers). Unattributed controller mail says `from UNKNOWN` — read
it as "sender not establishable", never as a license to infer one. The label
is trusted descriptive metadata, not lease-validated; authorship proof
remains the capability-derived author digest.

## Patch flow — mail is how work leaves a controller

Do not push to the remote to land a branch. Post typed mail; the receiving
controller applies it.

```bash
git format-patch --stdout origin/main | python3 <skill-root>/scripts/goalflight_messages.py post \
  --dispatch-id <topic-slug> --type merge-request \
  --to-controller <label> --subject '<what the patch does>' \
  --text-file /dev/stdin
```

`patch` is the same apply path with a unified diff. Findings and questions use
the same `post` command with `--type finding` or `--type controller-question`.

`relay --drain` leads with those types. A merge-request/patch line is one line:
what it carries, who sent it, and the next command (`git am` for an mbox
patch, `git apply` otherwise). The body is in the receipted envelope
(`relay --drain --json`, or `read --dispatch-id <id> --last 1`). Worker-terminal
state-change notices still appear; they sort after signal.

## Persistent newline wake (hosts with a stdout monitor)

Prefer **one** supervised feed when the host has a monitor whose contract says that
each flushed stdout line becomes a controller notification. Arm this once through
that monitor operation itself, with the repository as its working directory:

```bash
python3 <skill-root>/scripts/goalflight_messages.py supervise \
  --project-root "$PWD" \
  --controller-label "$GOALFLIGHT_CONTROLLER_LABEL"
```

Set `timeout_ms` to the host maximum. Claude Code caps a monitor at 30 minutes and has no persistent option; on expiry the controller is deaf until it re-arms `supervise`, which renews the lease before arming. If re-arm prints `did-not-arm: an existing supervisor remains live`, the prior supervisor survived; do not start a second one. A persistent (unbounded)
monitor can also be killed for output volume: a child that falls behind its
siblings re-emits the unread backlog every cycle, the host kills the monitor,
no `type=stop` is written, and the controller goes deaf the same way.
`supervise` deduplicates mail by `(stream_id/dispatch_id, stream_seq)` across
all children for this stdout owner. Cursor changes and child restarts do not
replay delivered envelopes. Every distinct notice still forwards; there is no
distinct-volume cap or withheld count. Pending reports retain their snapshot
metadata while repeated items are removed. Escalations and listener health
records bypass deduplication. Bare `follow` remembers successful batches for
its stdout owner too; a partial or failed batch remains replayable. Delivery
memory never advances the journal cursor or survives an owner replacement.
After acquiring its exclusive monitor slot, a new follow owner releases a
matching unread ring reservation once. This permits recovery even when the
previous child flushed to the supervisor pipe before the host write failed.
Re-arm `supervise` when the host says the monitor expired. That start renews the lease before arming.

`supervise` spawns the stream, the configured backup doorbell pool, and the
watchdog from the same `coverage_rearm_commands` generator used everywhere else,
multiplexes every child's stdout line-by-line into its own stdout, restarts
deaths, and re-arms a doorbell after a ring. The host watches this one task.
Individual `follow` / `listen` / `--watch-follow` commands remain valid for hosts
that arm them separately; they are only offered after supervisor absence is proven.
If `supervise` is running, restart it; if detection is UNKNOWN, do not arm a
component until supervision is resolved. Doctor and status still read those waiters.

Do **not** grep the supervised feed: default is terse and Monitor-safe. Piping
through `grep` is how a bounded host monitor silently drops the pool (b-248):
the Monitor sees silence, exits 0, and EPIPE-kills `supervise`.

Default stdout emits one owned stream/backup/watchdog arm line, then only
actionable wakes: new controller-addressed mail, real faults, did-not-arm,
child death that needs re-arm, coverage loss such as 4/4 → 0/4, and a
**first or changed** dispatchable frontier as one
`{"kind":"next","payload":{"directive":"goal-flight next","id":"...","items":[{"id":"...","title":"..."}],"state":"projected","title":"..."}}`
reminder (ids and short titles), not a keepalive ping. An unchanged
frontier is never reprinted (b-271). The 15-minute floor is that identity
window; the 3600s supervisor interval is a silent peer probe, not a second
next emit. Journal remains the inbox; this reminder is Monitor-visible
only. Empty and unknown idle next records stay off stdout.
Periodic heartbeat, unchanged coverage, backoff chatter, healthy child
start/stop, and poll ticks are not controller-visible. Heartbeat remains an
internal last-ditch peer-liveness write and does not print unless `--debug`.
After listener startup, `supervise` computes a compact pulse on a daemon thread
with a three-second deadline. It is read-only: it does not post mail or update
the ledger. A timeout or read error emits one `{"kind":"pulse",
"unavailable":"..."}` line; the line may arrive after coverage. Its text
contains at most five short lines for the controller's lane, ready tasks,
capacity, due duties, an overdue-owner wake command, and an idle reminder.
The idle reminder requires ready work, zero live workers owned by this controller
in this project, and no controller-owned ledger activity in the last 15 minutes;
activity includes rows from other projects and rows without task ids. If ledger
rows are unreadable, the pulse omits the reminder. Consumers that handle known
`kind` values must ignore unknown values.

When a project duty reaches 2x its cadence, the sibling pulse prints a
`WAKE-OWNER` line containing the exact `controller-notice` post command followed
by `goalflight_cadence.py done wake:<duty>:<period> --controller-label <self>`.
The controller acts on that line and records it done after posting; the shared
cadence ledger then suppresses the same wake for that period. The owner handles
the intersession notice and records its own due work with the ordinary `done`
command. Due items and wake lines are instructions for the controller, not
side effects of pulse computation.
Use `supervise --chatty` to restore raw stream keepalives and advisory
frontier lines. `--debug` restores per-tick heartbeat and coverage. Exit is
never mute: reader-gone / EPIPE / monitor-drop prints a reason on stderr.

Do **not** run this with shell `&`, `nohup`, a detached dispatcher, or an ordinary
background-task surface that reports output only when the process exits. The host
monitor must own stdout directly. `supervise` rejects a regular-file stdout
before it starts children: `follow` dies on a file, so a redirected supervisor
would be deaf on arrival.

Each flushed line is a wake. In default terse mode, child kinds pass through as
follows:

- stream: events/faults/exits unchanged; each bare `heartbeat` plus advisory
  `frontier` pair becomes one `kind=next` reminder only when that frontier is
  a first or changed non-idle payload (ids and short titles). Unchanged
  frontiers are never reprinted; the 15-minute floor is that identity
  window, and the 3600s supervisor clock does not emit a second next line
- backup: pending headlines plus one `advance: <command>` line, or a ring
- watchdog: JSON `{"kind":"event",...}` with `listener-dead` / related payload
- supervise: `{"kind":"supervise","type":"arm"|"heartbeat"|"coverage"|"restart"|"stop"|"exit",...}`;
  default output keeps the startup `arm` line, actionable `restart` records
  (not healthy `rang`), and `stop` / signal-driven `exit` records with the exact
  supervisor `rearm` command while suppressing `live` / `target`. `--debug`
  independently restores per-tick `heartbeat` and `coverage` emission, and
  chatty output restores raw keepalives plus `live` / `target` diagnostics
- pulse: one compact startup JSON line with the controller's lane reminder;
  existing consumers must ignore this unknown kind if they do not handle it

Default `coverage` is silent except for operator-actionable loss (for example
4/4 → 0/4). `--chatty` restores change-driven `live` / `target` records.
`--debug` restores per-tick coverage.

The CLI's first write is
`{"kind":"supervise","type":"probe","reason":"stdout-peer-liveness"}`.
It proves stdout connectivity only, before migration and child spawn; it does
not prove armed coverage. Confirm the current generation's stream, two backup
listeners, and watchdog with a subsequent `--chatty` coverage record
showing `live=target=4` (4/4). Use `--chatty` when verifying startup; optionally
combine it with `--debug`. Bare `--debug` waits for the coverage tick
(3600 seconds by default), beyond the 1800-second monitor cap.
Default terse output has no full-coverage readiness record after the probe.
Supervisor process presence alone is insufficient. A subsequent startup `stop`
or child failure invalidates startup success and must be resolved before
proceeding. A later heartbeat is an internal peer probe and does not print
unless `--debug`.

Supervisor coverage is state-driven under `--chatty`: it emits at startup,
whenever `(live,target)` changes, and immediately when a slot stops or
restarts. Default terse mode emits coverage only for operator-actionable
loss (for example 4/4 → 0/4). Unchanged periodic coverage is silent unless
`--debug` restores per-tick heartbeat and coverage records. The supervisor's
own heartbeat is different from the stream child's heartbeat below: it
defaults to 3600 seconds (60 minutes) and remains an internal last-ditch
peer write unless `--debug` prints it. `RealHost.wait()` also watches stdout
for `POLLERR|POLLHUP|POLLNVAL`, so positive closure evidence wakes the loop
independently of that heartbeat. Production supervisor heartbeat values stay
within 60–14400 seconds. The stream child's 120-second heartbeat and the
watchdog's three-missed-interval threshold do not change. Actionable
`restart` and `stop` remain unconditional; healthy `rang` restarts stay off
default stdout. Receipt of `SIGTERM`, `SIGINT`, or `SIGHUP` emits `type=exit`
before child teardown; SIGKILL cannot be caught and therefore cannot emit that
recovery hint. Reader-gone / EPIPE / monitor-drop prints a reason on stderr.

The replacement predicate is structural: the emitting child must be the stream
and the parsed top-level JSON `kind` must be `heartbeat`. A stream event whose
payload mentions heartbeat, or a mail headline quoting one, still reaches the
controller. The supervisor's own heartbeat does not print unless `--debug`.

The supervisor's child-exit taxonomy:

| Child result | Supervisor action |
|---|---|
| rang (exit 0 after arming, or exit 0 whose arming was not sampled) | re-arm promptly |
| orphaned parent / controlling stdout closed | backoff as `orphaned-parent` / `orphaned-stdout` (named; not a live-pool condition for a supervised child) |
| exit 3 with no matching diagnostic | backoff as `exit-3-unclassified`; do not treat as contention |
| journal unreadability (exit 2, `journal-unavailable` / `journal-io-failure`) | retryable backoff; never `dead-lease-nonce` |
| short-lived fault (exit 2 after arming) | restart with backoff: 1s, 2s, … cap 120s; reset after a long-lived run |
| did-not-arm (leftover watchdog/stream lock, regular-file stdout — explicit markers, never a missed flock sample) | stop **that slot**, emit `type=stop` `scope=slot`; siblings keep running |
| three consecutive short non-journal exit-2 deaths | stop **that slot** as `permanent-exit-2` (visible, not healthy); do not absorb into silent backoff; does not use a sampled `armed` flag |
| dead lease nonce (capability-mismatch, `lease-nonce-not-live`, vanished live session; child listen/follow exit 5, even with empty stderr) | stop the supervisor, emit `type=stop` `scope=supervisor`, exit 3 |

A dead lease nonce is re-read through `goalflight_session_status.probe_live_session`
(the non-locking journal reader), never the write `Journal()` constructor and never
hand-constructed. On mismatch or a vanished **readable** live session the supervisor
emits `{"kind":"supervise","type":"stop","reason":"dead-lease-nonce","rearm":"<cmd>"}`
and exits 3.
An unreadable journal is "I could not find out" and stays retryable at both startup
and child-death. Under chatty output, `live` counts children observed holding a wake flock or that
emitted a durable armed/ring line, not PIDs that merely exist. A missed lock sample
on a successful ring re-arms; it does not stop the slot. Child-exit classification
reads the child's diagnostic channel (stderr plus structured child-exit JSON
reasons), never relayed mail headlines — a doorbell report whose subject contains
`stale-lease` is still a successful ring.

The decomposed three-command form below is still the fallback when a host arms
components as separate tracked tasks.

Arm the stream through that monitor, with the repository as its working directory
and this exact command:

```bash
python3 <skill-root>/scripts/goalflight_messages.py follow \
  --project-root "$PWD" \
  --controller-label "$GOALFLIGHT_CONTROLLER_LABEL"
```

Do **not** run this with shell `&`, `nohup`, a detached dispatcher, or an ordinary
background-task surface that reports output only when the process exits. Those forms
can keep the process alive but cannot turn its lines into controller wakes. The host
monitor must own stdout directly. Stderr is diagnostic-only and deliberately does not
wake the controller. `follow` rejects a regular-file stdout before it claims monitor
coverage; a log file is storage, not a wake channel.

The stream emits one compact JSON object per line. `kind` is always `event`,
`heartbeat`, or `frontier`; consume every object in a host batch independently rather
than assuming one line equals one notification. Event `payload.data` carries the full
message payload when it fits; an oversized payload becomes a bounded `summary` with
`truncated: true`, and its stream/dispatch identity remains available for
`relay --new --json`. A frontier always says `advisory: information-only`; it never
orders a mid-chunk controller to pivot. Every line, newline included, is strictly
below the measured 512-byte `PIPE_BUF`.

Frontiers come from the materialized task projection, never the mutating/locking
`goalflight_task.py next` path. They carry projection `age_s` and say `state:
projected`, or `state: stale` when the canonical task file is newer or the projection
is at least one hour old, so an old projected title cannot masquerade as an
authoritative instruction.

The default heartbeat is 120 seconds. The lower bound is host event-rate protection:
a seconds-scale heartbeat can make the host auto-stop a noisy monitor and recreate
deafness. The upper bound is detection latency: a reaped stream must become visible
within minutes, not by accidental later inspection. Production configuration rejects
cadences below 60 or above 300 seconds. Measurements on a box carrying
six-plus concurrent workers showed that a 30-second grace sits inside ordinary
scheduling jitter, so death requires three full missed heartbeat intervals (360
seconds at the default cadence). Every successful stdout record updates generation-
bound durable liveness state. The separately tracked watchdog below reads that state on
each poll; stale, faulted, missing, or invalid state makes it emit a structural
`event`/`listener-dead` record on stdout and exit. In the decomposed unsupervised
path that record carries the exact persistent re-arm command; under `supervise` it
keeps the reason but omits the component action, and recovery is a supervisor restart.
Unreadable follow state (journal-unavailable, journal-io-failure, busy,
vanished-witness, monitor-state-io) is retryable degradation, not death:
it must not set `backup_required` or a
`rearm_command`. Before acting on `listener-dead`, take positive control with
`relay --new` (does a new event round-trip, is mail arriving). If inbound coverage
is intact, the alarm is journal contention — heartbeats the supervisor cannot
read, not a stopped listener. Do not arm another doorbell; extras stick and
deepen the contention. Any event is also liveness
evidence and defers the next idle heartbeat, so a batched heartbeat never claims "no
mail" beside an event. An unchanged frontier emits only every 15 minutes; a change
emits on the next idle beat.

The monitor is tracked, not immortal. The host may reap it; stopped heartbeats make
that failure detectable. Keep **two** backup doorbells as separate tracked
tasks, each `--listener-slots 2`. During its existing bounded mail wait, a doorbell
also checks the generation-scoped watchdog lock. Once it has observed the watchdog,
or after the same 15-second startup grace used for persistent state, a missing
watchdog lock makes the doorbell release its own lock and flush a structural
`event`/`watchdog-dead` record. The unsupervised path includes the exact watchdog
re-arm command; `supervise` forwards the reason without that action, so restart the
supervisor instead. In the decomposed unsupervised path, arm the backup pool with:

```bash
python3 <skill-root>/scripts/goalflight_messages.py listen \
  --project-root "$PWD" \
  --controller-label "$GOALFLIGHT_CONTROLLER_LABEL" \
  --listener-slots 2 \
  --report-pending
```

Arm the watchdog as a third tracked task. It holds its own generation lock and never
claims a doorbell slot or reads the mail cursor:

```bash
python3 <skill-root>/scripts/goalflight_messages.py listen \
  --project-root "$PWD" \
  --controller-label "$GOALFLIGHT_CONTROLLER_LABEL" \
  --watch-follow
```

Arm the stream first, then the backup pool and watchdog. `--watch-follow` allows 15 seconds
for the stream's durable state to appear, preventing an invalid or missing state file
from becoming silent death. It is observer-only: `--listener-slots` and
`--report-pending` are ignored with a warning, and the diagnostic prints the separate
backup command. Persistent coverage is four required slots: one live, healthy
monitor stream, two backup doorbells, and one watchdog. Status, entry hints, and fleet
output use that shared `live/4` predicate; after stream loss the surviving backup pool
and watchdog report persistent coverage `3/4`, never a portable `1/4` pool. Override
with `GOALFLIGHT_PERSISTENT_BACKUP_SLOTS` (default 2; how many backup
children `supervise` starts). `--listener-slots` is a live-depth ceiling.
A shortfall is degraded, not binary-dead: a controller with some
doorbells still covered should top the pool up, but must not raise live
depth above the cap.

This is a bounded witness chain, not complete failure coverage. A lone watchdog death
is loud, and correlated stream-plus-watchdog death is still loud while the backup
survives. The backup cannot witness its own hard death. If the host reaps every
tracked task, no controller-session process remains to emit a line; if the machine is
suspended, no line can be emitted until a tracked process runs again. Full coverage
would require a process the host is not watching. `supervise` is that supervisor
when it is the one tracked task; it still cannot outlive the host reaping that
task. The doorbell witness therefore shrinks the silent window and moves the last
unwitnessed link one hop; it does not make persistent coverage reap-proof.

An `EPIPE` is the only proof that the controller side is gone; the stream exits and
releases its monitor slot. A cursor-ring reservation is rolled back if delivery did
not complete, so the replacement stream or backup can emit the same unread event.
`EAGAIN`/`EWOULDBLOCK` retries without rewriting the buffered line, but is bounded at
60 seconds: prolonged backpressure records a durable fault, releases the monitor
flock, and lets the backup wake with the fault. Journal, cursor, and ring failures
emit a structural `event`/`listener-fault` stdout record before exit; stderr remains
supplemental diagnostics only. The one exception is transient journal busy: it is a
load symptom, so listeners outlast it (single degrade/recover notices, bounded by a
300-second continuous-failure window) instead of faulting. The first bounded
operation completes before that clock starts, and expiry can be observed after one
30-second backoff plus one final 10-second operation. Bounded listener reads/writes
carry the same absolute operation deadline through lock, connect, query, and
transaction stages, so continuous busy is bounded at 350 seconds plus scheduler
delay instead of composing hidden stage budgets. That is also the bound for the
human-readable backup: it batches all
synthetic attention carriers through one bounded journal read and materializes every
receipt under busy tolerance before persisting either the arm high-water or ring
reservation. A failed stdout delivery rolls its exact claim back so a replacement
can report the unread cursor. A verified-vanished journal
still faults immediately; journal path identity/stat I/O and exhausted present-path
open retries are also fatal rather than being mislabeled as busy. The busy bound
depends on elapsed time, not retry count: an earlier stage or the first timeout=0
connect may spend the absolute deadline and correctly stop after one attempt.

`--listener-slots`, `GOALFLIGHT_LISTENER_SLOTS`, and
`GOALFLIGHT_LISTENER_LOW_WATER` tune only portable `listen`. Persistent backup
depth is `GOALFLIGHT_PERSISTENT_BACKUP_SLOTS` (default 2). `follow` rejects the
CLI flag and warns when either portable pool environment variable is present; an inert
accepted knob is not a valid stream configuration.

## Portable pop-one listener pool

Use this path on codex, grok, cursor, opencode, and any other host with no persistent
stdout monitor. Do not launch `follow` there: a stream whose lines are not watched
provides no wakes.

Grok Bot uses one tracked `goalflight_grok_bot_listen.py` arm with
`--listener-slots 1`; do not use the generic four-listener recipe below for that
controller. A second arm reports the incumbent PID and exits 3.

Hosts whose `listen` tasks die when a local-exec session drops (Grok Bot via a
registered Mac) keep two independent doorbells: portable exit-as-wake `listen`
and an optional outbound HTTP webhook. Either may fire; both may fire.
Duplicate wakes are OK (peek the journal; stay quiet if nothing is pending).
The webhook is an alternative doorbell, not a second inbox — mail bodies never
leave the laptop journal. The operator is not the mailman. Deafness is both
`listen` unarmed *and* the webhook failing or unconfigured. See
`docs/hosts/grok-bot.md`. Claude keeps `supervise` on Monitor; do not treat the
webhook as a Monitor replacement.

Arm a pool of four tracked background tasks for the active lease. Four is the default
slot count — depth is resilience, not efficiency, and survives three missed re-arms.
Repeat this same command four times through the host's tracked-background-task
surface:

```bash
python3 <skill-root>/scripts/goalflight_messages.py listen \
  --project-root "$PWD" \
  --controller-label "$GOALFLIGHT_CONTROLLER_LABEL" \
  --report-pending
```

Each listener holds one `listener-slot-N` lock. When foreign waking mail is newer
than the cursor, the listeners race to stamp that cursor version; exactly one wins
and exits, while the others stay blocked. Cursor advance changes the version, so
leftovers or later arrivals may cause another survivor to ring. Pending-at-arm
reports are at-least-once: racing or crashed claimants can produce duplicate rings.
Controllers acknowledge by stream position, so duplicates are harmless. The stamp
persists independently of process lock ownership, making crash staleness a version
comparison rather than a guess about which process lived.

Self-authored events carry an author digest derived from the lease capability the
poster actually presented. Only that digest can suppress a ring or plain relay
headline; source labels are descriptive metadata and never prove authorship. Events
without a proven author digest remain visible. Self-authored rows remain cursor items
and are advanced as read receipts by a drain alongside foreign mail.

`--report-pending` prints only terse pending headlines followed by one exact
`advance: <command>` line; the full pending-at-arm object is available only with
`--json`. The listener stays armed above that reported high-water. A normal ring is
still only a doorbell; peek authoritative mail after it when processing needs more
than the drain headlines:

```bash
python3 <skill-root>/scripts/goalflight_messages.py relay --new --json
```

After processing the returned items, advance exactly their server-known positions and
carry the snapshot's cursor version and per-stream tokens, then re-arm. Producer
admission is strictly monotonic per stream: a new explicit sequence at or below that
stream's high-water is renumbered to the next position. Each token fingerprints the
recipient-visible live range at or below its requested position, including projection
state. Advance rejects if that exact range changed or still contains an unprojected
row. A fabricated position, a future version, an already-advanced position, or a stale
lease loses; aggregate version churn from another stream or from an arrival above the
requested position does not invalidate a safe command:

```bash
python3 <skill-root>/scripts/goalflight_messages.py advance \
  --project-root "$PWD" --controller-label "$GOALFLIGHT_CONTROLLER_LABEL" \
  --cursor-version <version> --stream-snapshot '<stream>=<token>' \
  --position '<stream>=<seq>'
```

The portable steady-state loop is:

1. Keep four tracked `--report-pending` listeners armed — four separate
   tracked background calls, never a shell `&` loop (one harness task
   cannot own four doorbells).
2. One rings; use `relay --drain` when its headlines settle every item, or peek,
   process bodies, and advance explicitly.
3. Re-arm toward target on a ring (exit 0): the listen exit (and a lease
   claim while work is in flight) prints the exact remaining-depth
   commands, numbered, one per missing slot. Issue each as its own
   tracked background task. Exit 5 is settled did-not-arm — do not re-arm
   that nonce. Exit 2 is retryable journal unreadability, not a dead nonce.

Never advance before processing is settled. If all slots are occupied, startup
reports their exact PIDs and says not to kill by pattern. If all listeners have rung
and none was re-armed, entry hints report `n=0`; if the default pool is short, they
report `n=1/4` and the exact `--report-pending` re-arm command once per missing slot. A listener
reparented to PID 1 waits through a short startup grace, then refuses with one exact
re-arm command: its exit cannot wake an untracked parent. Superseded, orphaned,
signal, stale-lease, corrupt, upgrade-required, journal-unavailable, and
journal-io-failure exits remain durable audit rows. A listener never renews the
controller lease. Exit 4 is the detached
refusal; it is not POSIX 128+signal. Bulk exit-144 reports (128+16, SIGURG on
macOS) are not detached-listener deaths — detached exits 4.

Supervisors must branch on the listener's exit code instead of blindly restarting:

| Code | Meaning | Supervisor action |
|---:|---|---|
| 0 | Ring: waking mail won the cursor-version claim. | Process the reported or authoritative mail, advance only settled positions, then issue each printed remaining-depth command as its own tracked background task. |
| 1 | Timeout: no waking event arrived before the requested deadline. | Treat it as a clean timer expiry; re-arm only when ongoing coverage is still required. |
| 2 | Infrastructure or corruption failure, including an unreadable journal or holder witness. Retryable; not a dead nonce. | Preserve the one-line diagnostic, repair or escalate the journal/wake substrate, and avoid a restart loop until the fault is cleared. |
| 3 | Contention, supersession, orphaning, or stale lease. | Run `python3 scripts/goalflight_process_census.py` before process cleanup; reconcile lease/PIDs, never kill by pattern, and re-arm only under the current lease. |
| 4 | Detached-listener refusal: its exit cannot wake a tracked controller. | Use the emitted command to launch a tracked background listener; do not detach it again. |
| 5 | Did-not-arm: the lease nonce is known-dead or does not match the live session. This process never waited. | Do not treat as a ring and do not re-arm this nonce; the stderr reason names the settled cause (`lease-nonce-not-live`, capability mismatch, or no live lease). |
| 128+N | POSIX signal N. On macOS 144 is SIGURG (16). | SIGURG is logged and the listener stays alive (kernel default is discard). A terminating signal releases the slot before the journal audit and exits within 2 seconds, even if cleanup stalls. Empty 144 is a harness report, not this refusal. |

The held-lock ledger, not coverage rows or `ps` output, drives the missing-listener
reminder. Coverage rows retain audit and supersession history only.

Use `goalflight_status.py --wait <ids>` only for an unclaimed fixed-set join. Its mail
watermark is journal-derived and monotonic: admission never creates a new position at
or below the stream high-water, and cursor advancement cannot erase the wake.
