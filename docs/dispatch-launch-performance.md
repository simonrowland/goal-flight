# Round 16: restore deployed lsof semantics for 1.7 — 2026-10-29

Code/test commit `82e2429669c088d120dab036be7eabbcbcdb4cbd`, after `ca52168f` and the intervening `205e1b1b` diagnostic. No push, deployment, live config edit or shared-box state edit.

The controller's gate 41 found 124 candidate-only failures under concurrent Studio load. Native census UNKNOWN results retained otherwise reclaimable seats. Per controller direction, the pool's native cwd implementation and its tests are deleted, with no switch or second implementation left in 1.7. Earlier native-focused green results below did not establish availability and are superseded by this rollback decision.

Source-text and AST comparisons against deployed `29814c79` show seven identical functions, with no residue: `_process_cwd_snapshot`, `_seat_cwd_snapshot`, `_validate_seat_cwd_at_claim`, `_read_process_cwds`, `_process_cwd_under_seat`, `_holder_validation_reason`, `_validate_holder`. Shared census uses `lsof -nP -d cwd -Fpfn`; fresh chosen-seat evidence uses `lsof -nP -a -d cwd +D <seat> -Fpfn`. Deployed parsing, deadlines, UNKNOWN refusal and holder validation are restored exactly. Resume and mount-warning tests match deployed. The remaining dead-legacy-holder test difference injects failure through `run_with_deadline`, the execution seam actually used by lsof, instead of the bypassed `subprocess.run` seam.

The remaining production diff preserves project/journal path memoization, launch-scoped ledger reuse with the racy-clean rule, early candidate filtering and preparation of only the chosen seat. Acquisition uses the unchanged holder validator for early filtering, shares its census across pure eligibility skips, and invalidates it once preparation starts. These change call frequency; census and holder decision functions are unchanged.

Studio verification: the focused lsof parser/mount-warning module and recorded-seat resume census test passed **30 tests, 0 failed, 0 skipped** on **`example-box-1.local`**, clean `82e24296`, pytest 37.52 s / wrapper 45.58 s. Non-pair request `a883391ae12049e1bc78243ee756147b`, run `37006a0453bc486d88b874f1ec1daaec`; prescribed remote config read-only, no fallback.

The full regression acceptance run on **`example-box-1.local`** at clean `82e24296` finished **508 passed, 25 failed, 1 skipped**, pytest 1583.99 s / wrapper 1586.40 s. Non-pair request `49f472114a8b4228bdb9f2f8b59a5360`, run `28b3d41167614148bcffd722f7fd6c4b`, no fallback. Its command includes complete `test_worktree_seat_pool.py`, `test_dispatch_worktree_pool.py`, `test_worktree_gc.py`, and the three remaining selectors in `test_dispatch_final.py`, `test_reap_dispatch_homes.py`, and `test_watchdog_death_report_once.py`. A command-to-list check confirms all 106 selectors in the regression file are covered; the brief's 124 count includes parametrized cases.

Visible launch failures refused before cwd/seat allocation because home/state/codex free space was approximately 16.2–16.4 GB, below the existing 20 GB floor. The captured stdout is a truncated tail, so not every initial failure has a full traceback. The candidate-ordering and 0.6-second allocation-lock failures both passed an unchanged-code targeted rerun: **2 passed** on the same Studio, pytest 15.94 s / wrapper 21.86 s; request `213ebb509294495f81513011ed056e8a`, run `6da762bf29794f419acc91eb9699fd6c`. Its snapshot `a9c5384c` differs from committed code only in this receipt draft.

The remaining-failure rerun finished **0 passed, 23 failed** on the same Studio, wrapper 83.82 s; request `32bd78f5d28d49bcb5545b27d678577a`, run `f0c8023f2d2d477f80245863e26317f5`, snapshot `f38f6357` (code unchanged, receipt draft only). Visible launch failures again report the existing disk floor, now at 18.5 GB free. No floor override, manual cleanup, live config change or shared-box edit was made. Acceptance remains **blocked on a Studio with sufficient free disk space**; a green full run is still required. The 30 focused passes and two successful reruns do not clear the red acceptance run.

Laptop timing on `sample-workstation`, deployed `29814c79` versus `82e24296`: sequential solo arms, one unmeasured warmup then five measured launches each. Both used fresh local clones and isolated state, 8 seats, 8,297 terminal ledger rows, three seats held by real flocks, two ignored-file collisions with the new target and three reusable seats. A real bash-shaped dispatch ran a trivial Python worker. Measurement starts before dispatcher imports and ends when `dispatch.main` returns; CPU includes dispatcher self and waited children, excluding detached watcher CPU and fixture setup/settlement. RAM detection was fixed to 64 GiB in both harness processes. This reconstructs the earlier fixture shape; absolute times are not asserted comparable with earlier rounds' missing scratch harness.

| Revision | Wall samples (s) | Median wall (s) | CPU samples (s) | Median CPU (s) | lsof calls/launch |
| --- | --- | ---: | --- | ---: | ---: |
| `29814c79` | 36.964, 27.445, 37.779, 28.738, 28.119 | 28.738 | 9.147, 7.507, 8.581, 7.730, 7.272 | 7.730 | 2 |
| `82e24296` | 25.208, 24.959, 22.306, 22.731, 21.698 | 22.731 | 6.534, 6.602, 6.329, 6.250, 5.976 | 6.329 | 2 |

The candidate median is 20.9% lower wall and 18.1% lower CPU in this observational comparison. Every measured launch issued one shared query and one chosen-seat `+D` query. Warmup used six lsof calls on deployed versus two on candidate: early filtering avoids fresh queries and preparation for both ignored collisions. After warmup those seats are already ineligible in both arms, so measured call counts are equal. Host load was not controlled; five sequential samples do not establish a universal speedup.

Python compilation and `git diff --check` passed. Controller review and deployment gates remain separate.

---

# Round 15 targeted lsof identity and unresolved shared evidence — 2026-10-29

Base `3871f78c`. Targeted identity fix `dd2ea987`; steered shared unresolved fix `598ef06f`; bounded live-test sampling `bb414f6e`. No push, live config edits, shared-box state edits or deployment.

The same targeted cwd query now requests `-FpfnDi`: pid, cwd fd, name, vnode device and inode. Local macOS evidence: `D0x100000d` parsed as unsigned hexadecimal equals stat device `16777229`; decimal `i2141548582` matched the seat inode. The installed lsof manual describes D as `0x<hexadecimal>`. No fsid or major/minor guess is used. The strict parser requires one usable unsigned 32-bit D and positive unsigned 64-bit i per recovered row, retaining both in `_CwdSnapshot.identities`. Missing/malformed fields refuse. Native merging checks that each recovered row has identity metadata; classification can no longer derive its expected vnode from the recovered name itself.

Regressions cross chosen/shared classification with matching inside-seat identity, a reported outside pathname naming a different object, missing D, missing i, malformed D and invalid i. Matching identity retains occupancy; all other cases remain UNKNOWN, with exactly one targeted query and no full-host fallback. A live one-pid query through the real parser independently matched stat device/inode.

Steer 1 fixes shared-census availability: native unresolved rows now carry an explicit unresolved marker and their vnode identities. Every current shared classification is a decision for a particular seat, so it resolves those rows with one walk of that seat's directory identities. A foreign deleted/replaced reported pathname does not block the candidate; a matching unresolved vnode retains the seat. This applies to shared holder filtering and safety predicates through their common classifier. The existing fresh chosen-seat check remains authoritative and retains its own unresolved-directory walk. Validated rows still use bounded lstat ancestry and the original leaf-identity recheck. No shared UNKNOWN is reinterpreted as free. Deterministic inside/outside unresolved tests require exactly one walk.

The new live-process-table test requires an empty scratch seat to classify False and a live child cwd in its descendant to classify True. It takes at most ten fresh censuses for each definite verdict: host churn can delete a previously validated pathname between census and classification, and that transient still refuses as UNKNOWN. Persistent UNKNOWN fails the test. The first laptop version without retries failed on that genuine transition; diagnostic sampling saw `[None, None, False, False, False]`. The final laptop run on **`sample-workstation` passed 1 test in 1.96 seconds**, with observations **`[False]`** and **`[True]`**. It used isolated state and scratch beneath the dispatch TMPDIR with a 120-second subprocess cap.

Studio evidence:

- `dd2ea987`: **97 passed on `example-box-2`**, wrapper 16.43 seconds; request `70208758fb65465dabe15a7642996a05`, run `10e23765ece14cff8830c835a11e92fa`.
- `598ef06f`: **98 passed, 2 failed on `example-box-2`**, wrapper 20.51 seconds; request `e7a87b326dcf4c13adc08d7048d9f5d1`, run `567096321fd947f889cd3e834ae74820`. Failures were `test_native_fresh_check_detects_real_child_in_seat_subdirectory` (UNKNOWN snapshot) and `test_deleted_cwd_uses_reported_path_without_lsof[True]` (UNKNOWN claim). The newly added live test passed in that run. These failures are reported without claiming baseline equivalence.
- Final clean `bb414f6e` non-pair focused run: **100 passed, 0 failed, 0 skipped on `example-box-1.local`**, wrapper 12.99 seconds; request `282f42dfffb5417294baef492f2919c3`, run `a79b2d5222c74453885bd035cc3dad44`. Coverage is complete `test_native_cwd_census.py` and all recorded-seat resume census modes, including the live real-process-table empty/occupied test. The prescribed absolute remote configuration was read-only; no local fallback. This final focused green run does not erase the earlier failures.

Self-review checked identity parsing/merge, missing-evidence refusal, unresolved-row propagation, per-seat directory-walk reuse, and preservation of deadlines and ancestry rechecks. Python compilation and diff whitespace checks passed. Earlier full-module failures remain unresolved; controller review and deployment gates remain separate.

---

# Round 14 race-safe, bounded ancestry — 2026-10-29

Base `2f7a0816`; code/tests `f11f99d48a5cf7836721f16e7bfb0a9865407e7b`. No push, live config edits, shared-box state edits or deployment.

Native cwd rows now preserve the validating vnode device/inode and the census deadline in a private list subclass. It retains the existing pid/path iteration and list comparisons; this metadata is internal, not a public API or wire-format change. The same metadata survives chosen-seat filtering. Lsof-only snapshots also retain their existing deadline and take a leaf identity at classification because they do not supply a native vnode.

Both chosen-seat and shared-census classification now walk lexical ancestors with lstat, without realpath. Every symlink ancestor and every lstat error yields UNKNOWN. After all ancestors have been read, the leaf is statted again and must match its original native vnode identity: a rename/replacement during traversal cannot silently substitute an outside directory for the previously validated cwd. The APFS parent-chain identity rule remains; unresolved native rows keep the existing directory-identity walk.

Ancestry work runs in a bounded daemon thread under the minimum of the caller's deadline and the snapshot's original deadline. Checks precede each stat/lstat, and late or unfinished results are discarded. This bounds a stalled filesystem lookup as well as normal traversal. Shared classification cannot reset the census budget; error/expiry remains UNKNOWN through existing retry/refusal paths without a full-host lsof fallback.

New tests exercise both callers with an actual rename of a seat ancestor followed by a symlink to an outside subtree, a replacement directory with a different leaf inode, a deadline expiring mid-walk, and a stalled lstat. Each refuses; the tests forbid lsof fallback. Existing case/firmlink alias and normal occupant/sibling exclusion cases remain and now model lstat directory modes. Unresolved-vnode, permission-gap and iteration-error coverage is retained.

Self-review checked identity metadata preservation, leaf comparison against the native reply, symlink rejection, shared deadline propagation and late-result rejection. Python compilation and whitespace checks passed. Earlier full-module failures remain unresolved; this focused run does not clear them.

Focused non-pair Studio verification: **85 passed, 0 failed, 0 skipped on `example-box-3.local`**, wrapper 30.52 seconds. Request `76ec605297e2484a9499998680e14b6e`, run `c06e400e02f3454da07055d57c47355d`, clean code/test head and snapshot `f11f99d48a5cf7836721f16e7bfb0a9865407e7b`. Coverage: complete `test_native_cwd_census.py` and all recorded-seat resume census modes. Prescribed absolute remote configuration read-only, no local fallback. Controller review and deployment gates remain separate.

---

# Round 13 identity ancestry membership — 2026-10-29

Base `4bf12626`; code/tests `afe9e16b6552a82c658ea26ad54a8dbb8a74f0a6`. No push, live configuration edits, shared-box state edits or deployment.

Both cwd membership checks now stat the seat root, then compare that `(st_dev, st_ino)` with the cwd directory and each ancestor, proceeding upward until a match or filesystem root. APFS has no directory hard links, so each directory has one parent chain: matching a seat root identity on that chain proves membership regardless of case, firmlink or `/private` spelling. Ordinary symlinks are followed with realpath before ancestor traversal; there is no case folding or volume-prefix normalization. The round-12 `_cwd_comparison_path` and its `/System/Volumes/Data` rule have been deleted; no other caller required them.

The chosen-seat native filter deduplicates cwd paths within its census and uses this ancestry predicate. The shared candidate predicate uses the same helper before its existing pid-liveness check. An ancestor stat error is UNKNOWN; the chosen-seat path returns UNKNOWN directly instead of trying lsof. Shared callers retain their existing bounded retry/refusal behavior. Unresolved vnode rows still use the existing chosen-seat directory-identity walk, unchanged in this round.

The replacement regression exercises both fresh chosen-seat validation and shared holder refusal for `/Users` versus `/users`, both directions of the Data-volume alias, and `/tmp` versus `/private/tmp`. A sibling `/x/s-10/sub` is outside `/x/s-1`; an injected stat failure at an intermediate ancestor refuses. Tests explicitly forbid lsof and the unresolved-directory walk for these validated rows. Existing unresolved-vnode, mount/dirent, iteration-error and per-pid-gap tests remain.

Self-review found no remaining commonpath/prefix cwd membership comparison in the pool. No new dependency, public API, schema, wire format, alias table or persistent cache was introduced. Python compilation and diff whitespace checks passed. Earlier full-module failures remain unresolved; a focused result does not supersede them.

Focused non-pair Studio verification: **77 passed, 0 failed, 0 skipped on `example-box-3.local`**, wrapper 43.42 seconds. Request `b927a2f3bf2f4fb1a01efd68d2f55846`, run `97ef9d9b8f2643eebb1dd9a2d92b7d60`, clean committed head/snapshot `afe9e16b6552a82c658ea26ad54a8dbb8a74f0a6`. Coverage: complete `test_native_cwd_census.py` and every recorded-seat resume census mode. Prescribed absolute remote configuration used read-only; no local fallback. Controller review and deployment gates remain separate.

---

# Round 12 firmlink identity correction — 2026-10-29

Base `c2ce2309`; code/tests `81839f83f0753d01c698322befb76a655ec668cf`. No push, live configuration edits or deployment.

Validated cwd paths now compare across the macOS Data-volume firmlink spellings. `_cwd_comparison_path` first applies realpath, then strips `/System/Volumes/Data` only if stat of the full and stripped paths has identical device/inode. Firmlinks connect the system and data volume namespaces without being symlinks, so realpath alone leaves different strings for one directory. The identity check prevents a similar-looking path for a different object from being folded. Both chosen-seat filtering and the subsequent shared occupancy predicate use the same helper; otherwise a retained native row could still be discarded by the final prefix check. Reported cwd rows are preserved. The shared census itself is unchanged.

Steer 1 folds the second review's directory-walk finding: every directory identity now uses `(st_dev, st_ino)` from the same stat result. DirEntry.inode is no longer used, because even same-device firmlink entries can carry a synthetic dirent inode that differs from the cwd vnode. The walk still runs once for unresolved chosen-seat rows, walks only directories, does not follow symlinks, observes the existing deadline, and refuses walk/iteration errors.

Regressions exercise the real chosen-seat refusal with validated native rows in both directions (`/Users/.../seat` versus `/System/Volumes/Data/Users/.../seat/sub`), and both directions with different devices to prove distinct objects do not fold. These cases forbid lsof and the unresolved-row walk. The existing unresolved-vnode effect-site test now includes a same-device fake directory whose dirent inode differs from stat's inode, crossed with all four resolver outcomes; it must retain the seat. Existing mount-point and iteration-error cases remain.

Self-review: the normalization has one identity-checked prefix rule, no guessed filesystem mapping or new fallback. Paths without that prefix retain their realpath comparison. Stat errors leave a spelling intact rather than assuming equivalence. Python compilation and diff whitespace checks passed. The earlier whole-module red gate remains unresolved and is not superseded by a focused result.

Focused non-pair Studio verification: **75 passed, 0 failed, 0 skipped on `example-box-3.local`**, wrapper 36.74 seconds. Request `0259d887bb98494193688d7c26fc71f4`, run `10012b95d3f24f0795e542071a02aefa`, clean committed head/snapshot `81839f83f0753d01c698322befb76a655ec668cf`. Coverage: complete `test_native_cwd_census.py` and every mode of `test_completed_writer_resume_uses_its_recorded_seat_census`. Prescribed absolute remote configuration used read-only; no local fallback. Controller review and deployment gates remain separate.

---

# Round 11 per-pid UNKNOWN audit — 2026-10-29

Base `d65ce6ad`; code/tests `e93d8ca2`. No push, live configuration edits or deployment.

The 1.7 census was partially safe, but not fully safe. UID lookup failures and targeted lsof command failures already raised `_CwdEvidenceUnavailable`, which shared/chosen-seat callers preserve as UNKNOWN. However, targeted lsof returning a successful empty/partial result did not check its omitted pids; that could directly authorize an empty seat. Some per-pid resolver/decoding failures returned the same None as unavailable libproc and could start a host-wide census. Those gaps are now sticky UNKNOWN. Only a proved exited pid may be omitted from targeted recovery; an inaccessible pid is not proved exited. Non-permission errors on other-user pids no longer use the permission-only skip. Missing/failed libproc initialization or global enumeration retains the bounded full-host fallback. Deadline exhaustion still refuses.

Path audit and regressions:

- Shared census/holder validation: inject a live own pid with unreadable cwd and an empty targeted reply; both existing retry attempts remain UNKNOWN (`census_pid_gap`), with no host-wide query. Also cover failed UID lookup and non-EPERM EIO.
- Chosen-seat check: same three failures reach the real claim validator and refuse `worker_cwd_unknown`; no host-wide or +D query can wash out the gap.
- Read-only reaper: use the real unowned predicate with a terminal dead-owner ledger record and the same three native failures; checkout remains, pin/removal is forbidden, and retry calls remain targeted. The reaper already preserved None, so no reaper implementation change was needed.
- Resume: extend the existing recorded-seat census scenario with an omitted-live-pid mode below the native wrapper. Both attempts retain `census_pid_gap`, no full census runs, and no worker launches. Resume implementation already preserved None.
- Watch: native open-file UNKNOWN followed by a targeted empty reply returns no trace; exactly one pid-scoped lsof query, never a host-wide fallback. Watch does not release seats, and its existing no-trace behavior remains unchanged.

Tests reuse the existing native libproc fake/real live current pid and the existing resume fixture. Older resolver-error tests now require no full-host fallback rather than allowing one. Self-review checked that `_CwdEvidenceUnavailable` survives the bounded thread and is caught as UNKNOWN by both cwd entry points. No dependency, public API, schema or wire format changed. Python compilation and `git diff --check` passed.

Focused non-pair Studio verification: **78 passed, 0 failed, 0 skipped on `example-box-2`**, wrapper 199.56 seconds. Request `271343b1948a44c89348cfa8bab84bf3`, run `baa0644b99914e758939eeb96bc484c3`, clean code/test head and snapshot `e93d8ca2ca6505acfc0bd17a58f0ba327de0c837`. Modules: complete `test_native_cwd_census.py`, complete `test_watch_churn.py`, and all modes of `test_completed_writer_resume_uses_its_recorded_seat_census`. The absolute prescribed remote configuration was read without modification; no local fallback. Controller review and deployment gates remain separate.

---

# Round 10 cwd fallback test audit — 2026-10-29

Base: `39fec440`. Test fixes: `3d0343a5c93910ce41db0d48754cf7d5d7cf901e`. Steered walk refinement/tests: `b03a900a52dd8d7c4f871640d06a23d9cea20d79`. No push or deployment.

Changed tests:

- `test_completed_writer_resume_uses_its_recorded_seat_census` (`test_codex_resume_dispatch.py`, five modes): retain the exact configured 30-second budget, but assert each fallback timeout is `29 < timeout <= 30`. Require a non-null shared deadline rather than the obsolete no-deadline expectation. Native UNKNOWN and lsof diagnostic injection were already correctly installed.
- `test_dead_legacy_holder_is_retained_when_cwd_census_is_unknown` (`test_dispatch_worktree_pool.py`, now six cases): cover both native UNKNOWN via the real bounded wrapper and native unavailability, crossed with lsof timeout, execution error and partial output. Inject at `goalflight_subprocess.run_with_deadline`, not `subprocess.run`; the latter is bypassed by the deadline helper's Popen path. Assert two native attempts, two fallback attempts with the exact cwd command, refusal and preservation of the seat's branch. This closes the remaining test seam after `e7a6a146` had already forced native UNKNOWN.

Steer 1 adds two directory-walk regressions to `test_unresolved_chosen_vnode_uses_one_directory_walk`, each crossed with four resolver outcomes. A synthetic nested mount has a covered-directory inode different from its mounted root, and a second stat would return yet another inode. The walk now uses the mounted device and inode from one stat result; normal directories still use readdir's inode. An injected iterator yields one directory and then raises EIO; the existing outer OSError handler returns UNKNOWN and the effect-site claim refuses without lsof. The prior implementation already caught iteration errors, so that branch needs coverage rather than another exception layer.

Final-head Studio verification: **63 passed, 0 failed, 0 skipped on `example-box-3.local`**, wrapper 50.27 seconds. Request `a0e3a527c6c2457987574f4b986fd74e`, run `d10b8e37efb24db8989df2567d3a8e8a`, code/test head `b03a900a`, snapshot `343ea4ff1645ebd75d4caab07c011bdafc0fdc7f`. The snapshot adds only this receipt to the committed code/tests. Coverage is the complete native-census module (52 cases, including all eight new mount/iteration cases) plus all 11 repaired resume/retention cases. No local fallback. This focused final-head run does not supersede the earlier full-module failures below.

Whole-tree audit used `rg` over all of `tests/`, including ignored text files, for `lsof`, `_read_process_cwds`, `fcwd` and the cwd snapshot helpers. No further repairs were needed:

| Test files | Evidence injection / disposition |
|---|---|
| `test_lsof_mount_stat_warnings.py` | Autouse fixture already forces native UNKNOWN; cwd cases patch `run_with_deadline`. Covers mount warnings, rejected diagnostics, exit-one and malformed records. |
| `test_native_cwd_census.py` | Fallback/unknown cases already control the native wrapper or its libproc/resolver inputs; deadline cases control the clock. Other `_read_process_cwds` stubs intentionally forbid lsof to prove native occupancy or inode-walk behavior. |
| `test_reap_dispatch_homes.py` | Scratch/open-handle tests exercise their separate lsof readers or inject their snapshots directly; pool-census tests inject `_process_cwd_snapshot`. No native census can bypass the injected unknown/occupied evidence. |
| `test_remote_ci_resident.py` | `_run_command` stubs exercise this branch's lsof-only node census directly. |
| `test_watch_churn.py`, `test_watch_trace_liveness.py`, `test_trace_liveness_layouts.py` | Explicit lsof/ps runners select the intended trace fallback; native open-file permission tests separately inject failed libproc reads and assert one targeted lsof call. |
| `test_wedge_watchlist.py` | Explicit runner or pure socket-name classification; socket reader is lsof-only on this branch. |
| `test_codex_native_launch.py`, `test_dispatch_worktree_occupancy.py` | Native-launch capability/lock-fd inspection, not pool census evidence; real lsof or direct capability runner injection. |
| `test_remote_ci.py` | Mentions lsof's resolved path semantics; occupancy tests inject the node evidence directly. |

Full affected-module Studio verification is **RED: 369 passed, 16 failed, 0 skipped**, on **`example-box-2`**, wrapper 3,125.65 seconds. Request `46aee8a6d396481cb396734082388ddd`, run `e89aa9652c1f472cbe23570b62fe4425`, tested clean committed head `3d0343a5` using the prescribed absolute remote config and `goalflight-full-gate` command id, without local fallback. Modules: complete `test_codex_resume_dispatch.py`, `test_dispatch_worktree_pool.py`, `test_lsof_mount_stat_warnings.py`, and `test_native_cwd_census.py`.

**All 11 repaired cases passed** (five resume modes and six legacy-holder combinations). The remaining failures are not those repaired cases. The failure output includes journal descriptions reporting `journal=unreadable`, 5-second synchronization/admission deadlines, a 0.5-second journal probe limit, and worker launch/replay timeouts. No baseline equivalence or environmental root cause has been established for them; this is not a green suite claim. They remain for controller assessment rather than changing unrelated tests in this chunk.

Complete failure list:

- `tests/python/test_codex_resume_dispatch.py::test_concurrent_resumes_claim_before_capacity_and_only_one_launches`
- `tests/python/test_codex_resume_dispatch.py::test_dead_preclaim_is_reconciled_before_retry`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_terminal_unknown_identity_retains_without_census`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_terminal_live_lock_identity_keeps_seat_held`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_terminal_reused_pid_with_different_start_token_retains_seat`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_prepared_holder_stays_held_with_state_description`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_starting_or_running_holder_stays_held_even_with_dead_pid[STARTING]`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_starting_or_running_holder_stays_held_even_with_dead_pid[RUNNING]`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_worker_dead_terminal_with_live_pid_stays_held`
- `tests/python/test_dispatch_worktree_pool.py::test_journal_terminal_dirty_seat_is_retained_without_quarantine`
- `tests/python/test_dispatch_worktree_pool.py::test_locked_journal_probe_is_bounded_and_keeps_seat_held`
- `tests/python/test_dispatch_worktree_pool.py::test_resume_racing_reclaim_serializes_without_losing_seat_work`
- `tests/python/test_dispatch_worktree_pool.py::test_unpinned_admission_retry_drops_first_candidate_preclaim`
- `tests/python/test_dispatch_worktree_pool.py::test_seat_survives_for_worker_lifetime_then_frees_on_death`
- `tests/python/test_dispatch_worktree_pool.py::test_writer_with_inherited_lock_fd_keeps_its_managed_seat`
- `tests/python/test_dispatch_worktree_pool.py::test_waiting_capacity_replay_does_not_insert_project_root_cwd`

Controller review and family A/B deployment gates remain separate. A separate read-only remote lease-status diagnostic failed DNS resolution for Studio 2 from this sandbox (`Could not resolve hostname`, exit 2); it was not retried and is separate from the completed remote gate result.

Learning: once a subprocess call has a shared deadline, inject command failures at `run_with_deadline`; stubbing `subprocess.run` no longer intercepts its Popen execution path. Self-review confirmed the changes preserve refusal/branch assertions and do not relax malformed, incomplete or failed census evidence.

---

# Round 9 chosen-seat inode walk and targeted permission fallback — 2026-10-29

Base: `4fe087dd`. Code/tests: `a079c606b8a8c33aa4a48ac5421dbdef17872da0`. No push or deployment. Controller review and deployment gates remain separate.

The chosen-seat check no longer equates fsgetpath ENOENT with unlinking. Every unresolved vnode (including unavailable resolution, permission errors, and failed revalidation) is matched against one directory-only scandir walk of the chosen seat. The walk records `(st_dev, st_ino)`, uses DirEntry.inode(), and records a mounted directory's own device/root inode. Matching unresolved rows retain the seat; nonmatching rows are outside it. A walk error or expired shared deadline refuses the claim without a full census fallback. The shared candidate census retains its existing reported-path classification and resolver-error behavior.

Unreadable cwd pids are checked with PROC_PIDT_SHORTBSDINFO for uid and zombie/exit status. Inaccessible other-user rows are skipped because unprivileged lsof cannot read those rows either. Same-user failures are batched into a single `lsof -a -n -P -d cwd -Fpfn -p <pids>` query and merged under the existing shared deadline. Its failure refuses instead of starting a full census. Unknown uid also refuses. `-Fpfn` preserves the existing strict cwd parser's fd validation as well as pid/name fields. Watch's existing native vnode/open-file reader now routes unreadable results to lsof for that single pid rather than returning an empty list. Doctor's ptmx reader and wedge-watch's socket reader already use lsof on this 1.7 branch; the parallel 1.8 native implementations are absent here.

Focused committed-head Studio request `7b4c6acd833446c6aab8492f0357e7b5`, run `6fe8c7846aef47c5b2ecd41006fa1fc4`, passed **75 tests on `example-box-1.local`**, pytest 8.15 seconds, wrapper 9.76 seconds. The prescribed absolute remote configuration was used, with no local fallback. Modules: `test_native_cwd_census.py`, `test_watch_churn.py`, `test_wedge_watchlist.py`. Coverage includes deep linked unresolved vnode refusal; outside-seat unresolved vnode accepted with zero lsof; walk error/deadline refusal; ENOENT, EACCES, unavailable resolver and mismatched revalidation; same-user targeted recovery/failure; other-user skipping; targeted open-file recovery; and existing live-process/deleted-directory/deadline tests. Python compilation and diff whitespace checks also passed. Full-suite and deployment A/B gates belong to the controller.

Read-only laptop measurements, hostname `sample-workstation`:

- Real sample-loop seat `/Users/me/Repos/sample-loop/worktrees/s-78`: **844 directories**. Five walk times: 0.7340, 1.0763, 0.5505, 1.1740, 0.3119 seconds; median **0.7340 s**. No files were opened for content and no seat was modified.
- Native process permission inventory: 1,886 readable, **282 other-user EPERM**, **0 same-user EPERM**, 1 ESRCH, 0 unknown uid; 0.0593 seconds. Therefore no natural same-user targeted fallback occurred in that sample. A separate real one-pid same-user cwd lsof query returned its cwd in **0.3322 seconds**; this measures targeted query cost, not a natural EPERM recovery.
- A normal reused-seat launch has one shared census plus one fresh chosen-seat cwd check. Three read-only executions of that exact pair against the real sample-loop seat made **0 lsof calls per pair** (shared rows 1,898 / 1,899 / 1,901; chosen rows zero). Pair wall times were 2.1957 / 0.4513 / 0.1270 seconds. These are cwd-stage counts, not a new end-to-end launch latency benchmark. A same-user unreadable pid adds one targeted lsof per census that encounters it; failed native initialization can still use the existing bounded fallback.

Self-review: identity walks run only for a chosen seat with unresolved rows, once per census, under its existing deadline and claim-lock discipline. No cached occupancy or new dependency, public API, schema, or wire format was introduced. The prior receipts below remain historical; their claims that ENOENT proves unlinking are superseded.

---

# Round 8 vnode identity resolution receipt — 2026-10-29

Base: `49525264`. Code/tests: `1956530ac1a0edd3118366796fae2123c48fc5c9`. No push or deployment. The short-unvalidated-path P1 and the steered explicit-outer-deadline P2 are addressed.

Every failed native cwd path/device/inode validation now calls macOS `fsgetpath` with the inode and mount fsid from the same vnode reply. This avoids guessing an APFS fsid from st_dev. A successful result must be absolute and stat back to the reply's device/inode before classification. ENOENT retains the reported absolute path in the shared candidate census, matching host-wide lsof's conservative reported-name filtering; the chosen-seat census omits that unlinked vnode, matching `lsof +D`'s live-tree walk. Other errors, unavailable APIs, unsupported filesystems, empty/nonabsolute resolution or revalidation failure return UNKNOWN and use bounded fallback/refusal. The old 768-byte exception is removed because identity resolution now handles every unvalidated path, including long suffixes. Shared deadlines and late-result rejection remain, and the caller deadline is now capped by `min(outer_deadline, now + timeout_s)` so 900 seconds of outer budget cannot extend a 30-second census.

The first empirical probe on this laptop (macOS 27.0.0) started a real child in `seat/deep/nested`. Its vnode reply's fsid `[16777229, 26]` exactly matched `statfs.f_fsid`; device was `16777229`, inode `2213511432`. `fsgetpath` returned the canonical full path (108 bytes, errno 0). After `rmdir`, the same object identity returned -1 / ENOENT (2), despite the earlier APFS observation that nlink stays 2. The live test independently compares the reply fsid with statfs on the current filesystem, resolves the child inode, and revalidates its actual device/inode. It then injects `/nested` into that child's otherwise genuine vnode reply, keeps real fsgetpath resolution, and proves that the chosen-seat effect site refuses the occupied seat without lsof.

Committed-head remote request `506b96b9ef3f4f4583b2bb6e38862cde` passed **80 tests on `example-box-1.local`**, pytest 8.71 seconds, wrapper 10.38 seconds, using the prescribed absolute remote configuration. Coverage includes real deleted cwd ENOENT both inside/outside a seat, conservative shared reported paths and omission from the chosen live-tree check, real deep-child resolution with injected short suffix, unavailable/denied resolver and failed revalidation UNKNOWN, the timeout/late-result/shared-budget cases, the steered 30-vs-900 regression, existing lsof diagnostics, ledger freshness/cache/late-owner refusal and the chosen-seat process-entry race. No matched-pair run was requested. Controller independent review and deployment gates remain outstanding.

Three isolated scratch mutations each failed their effect-site test: skipping identity resolution loses the injected live child occupant; retaining the unlinked row in the chosen census fails the deleted-object classification; restoring the uncapped outer deadline supplies 1000 rather than 130 in the 30-vs-900 test. All mutations were restored. Self-review confirmed that every non-ENOENT resolution failure is UNKNOWN, successful resolution is revalidated, and all potentially slow fsgetpath/stat work remains inside the bounded native daemon and its final deadline check. No dependency, public API, ledger format or schema changed.

Laptop launch evidence on `sample-workstation`: three supplied-prompt launches in the same isolated 8,297-history-row/eight-seat fixture used by round 6. **Lsof calls per launch: 0, 0, 0.** CPU / wall seconds were 5.916 / 41.804, 5.321 / 27.893, and 4.857 / 28.163. These are call-count receipts under uncontrolled fleet load, not a five-trial performance comparison or normal-load acceptance. CPU includes launcher self and waited children, excluding detached runtime; wall spans module import through launch CLI return, excluding interpreter-exit/receipt overhead. Every launch prepared one seat, made two native censuses and two ownership passes plus one independent pressure scan, reused old rows in the second ownership pass, and exported no dashboard inline. The broader ten-second wall target remains unmet in these observations.

Earlier receipts below are historical and superseded by this round where stated.

---

# Round 7 timeout review receipt — 2026-10-29

Base: `a6459d3b`. Code/tests: `d250dd0506ed39a08b7101154dccbff1dd7d3db9`. No push or deployment. Both remaining timeout findings in the round-6 review are addressed.

- The shared census computes one absolute deadline from the caller's deadline or its existing timeout. The chosen-seat census likewise computes one deadline from the existing 30-second budget. Native probing and lsof share that deadline; lsof receives only the remaining duration. Exhaustion returns UNKNOWN with `census_timeout` and does not start lsof.
- Native results require a finished worker and an unexpired deadline at observation. The worker also checks its deadline after its final native query/stat, and chosen-seat canonical classification checks before accepting its result. A result completed or observed late cannot authorize a seat claim.

Committed-head focused request `c34319c94cfa4996b917579f3cd61f12` passed **75 tests on `example-box-1.local`**, pytest 7.57 seconds, wrapper 9.05 seconds, using the prescribed absolute remote configuration. Deterministic clock tests cover partial and exhausted native budgets for both callers, zero lsof calls after exhaustion, and a total fallback budget of one second rather than two. Separate regressions reject a completed native result observed just after expiry and the final query/stat crossing expiry. Existing real stalled-query tests now require no fallback after consuming the budget. Deleted-cwd occupancy, long-suffix refusal, lsof diagnostics, ledger cache/late-owner checks and the chosen-seat process-entry race remain covered.

Four isolated scratch mutations each made their effect-site regression fail: resetting the shared fallback budget; resetting the chosen-seat fallback budget; removing the result-observation deadline check; removing the worker's final deadline check. All mutations were restored. Self-review confirmed timeout diagnostics remain UNKNOWN, call errors still use fallback when time remains, and locks, seat safety checks and ledger freshness are unchanged. No dependency, public API, schema or wire format changed.

No launch retiming was performed, as allowed by the brief: census, ledger, Git and dashboard work on a successful launch is unchanged; this patch adds deadline accounting/result-admission checks. The round-6 receipt below remains historical performance evidence, including its unmet ten-second wall target. Controller independent review and deployment gates remain outstanding.

---

# Round 6 reported-cwd classification receipt — 2026-10-29

Base: `a7435b47`. Code/tests: `1e105b6944f88802d9aeee367844835a2237dd34`. No push or deployment. The revised short-path rule removes both lsof fallbacks on this laptop while retaining the timeout and long-suffix UNKNOWN guard. **The 10-second solo wall target remains unmet under observed fleet load.**

The prerequisite was checked empirically before editing. A child in an empty directory was started, the directory removed, and its cwd sampled three times through `proc_pidinfo(PROC_PIDVNODEPATHINFO)`. On this macOS 27.0.0 laptop, all replies retained the identical absolute path, device `16777229`, inode `2212827671`, and nlink `2`; the child's `stat(".")` agreed. Lsof printed exactly that deleted path (exit 0). A second comparison against the existing problematic PID `92537` returned device `16777229`, inode `2104157359`, nlink `2`, and `/private/tmp/goal-flight-501/dispatch/example-dispatch.scratch/goalflight-b831-isolated-gate-8s4ygavb/repo`; lsof printed exactly that same path (exit 0). This is behavioral equivalence evidence for both failed rows, not a claim that zero link count proves deletion on APFS. The literal observed child values are documented in the real-process test, whose assertions compare the current run's vnode identity with its pre-unlink stat.

A successful native reply still requires a nonempty absolute UTF-8 path. Path stat/device/inode validation still runs. When validation fails, short reported paths now remain in the census and undergo the same canonical seat/descendant classification as lsof output; they are neither dropped nor treated as free. An unvalidated path of at least 768 bytes stays UNKNOWN: xnu constructs paths backwards into MAXPATHLEN=1024, so an exhausted-buffer suffix is at least MAXPATHLEN - NAME_MAX - 1 = 1024 - 255 - 1 = 768 bytes. The code comment records that derivation. Empty/relative paths, native call errors and incomplete replies retain fallback/refusal. The existing bounded daemon census, caller deadline propagation, chosen-seat fresh check, locks and ledger cache protections are unchanged. No dependency, public API, schema or wire format changed.

Stable-head focused request `72f6f8b4f4f949198be9d847cbe2602a` ran with the prescribed absolute remote configuration on **`example-box-1.local`: 69 passed**, pytest 9.10 seconds, wrapper 10.85 seconds. It covers real deleted-cwd children outside and under seats without lsof, short mismatched-path occupancy refusal, the 768-byte unvalidated suffix fallback, empty/relative paths, native query error and deadline handling, live current-user comparison, lsof diagnostics, ledger freshness/recent-row/cache guards, actual launch reuse, late-owner replacement refusal and the chosen-seat process-entry race. No matched-pair request was used; the controller still reviews and gates deployment.

Three isolated, bounded mutation probes failed as intended: restoring unconditional validation failure breaks the real deleted-cwd/no-lsof test; bypassing the length guard admits the unvalidated 768-byte path; dropping short mismatched rows breaks the actual seat occupancy refusal. All scratch mutations were restored. Self-review confirmed byte-length rather than character-length truncation guarding, canonical descendant matching in the existing consumer, and preservation of call-error UNKNOWN and the 30-second native bound. A smoke census returned 1,792 rows in 0.129 seconds on this laptop.

Timing uses five solo launches per revision on `sample-workstation`, with the same isolated 8,297-history-row/eight-seat fixture and boundaries as round 5. Three seats have blocked branch owners, two ignored-path collisions and three are reusable. Real shell workers receive supplied prompts; native account selection is excluded. CPU includes launcher self plus waited children and excludes detached runtime; wall spans startup/module import through launch CLI return after `DISPATCH-LAUNCHED`, excluding interpreter exit and receipt-write overhead. Setup and settling are excluded. Revisions ran sequentially with uncontrolled fleet load, so this is an observational laptop receipt, not the controller's controlled A/B. All ten launches succeeded.

| Five-launch solo median | Base | Candidate |
|---|---:|---:|
| CPU seconds (headline) | 13.213 | 5.100 |
| Wall seconds (tripwire) | 53.569 | 21.706 |
| Lsof calls per launch | 2 | 0 |

| Trial | Base CPU / wall (s) / lsof calls | Candidate CPU / wall (s) / lsof calls |
|---|---:|---:|
| 1 | 13.435 / 71.803 / 2 | 6.201 / 35.880 / 0 |
| 2 | 13.213 / 73.091 / 2 | 5.280 / 26.380 / 0 |
| 3 | 10.455 / 39.113 / 2 | 4.908 / 19.954 / 0 |
| 4 | 8.661 / 45.571 / 2 | 5.068 / 21.706 / 0 |
| 5 | 13.603 / 53.569 / 2 | 5.100 / 20.298 / 0 |

Every launch prepared one seat, made two native census calls, retained one shared candidate census and one chosen-seat fresh check, read ownership twice plus an independent pressure scan, resolved two root identities and one journal path, and exported no dashboard inline. Each second ownership pass reused old rows with zero JSON parses. The candidate removed lsof fallback in all five trials, including with the existing deleted-cwd process still present. CPU median decreased 61.4% and wall median 59.5%, but no normal-load acceptance or sub-ten-second claim is made. No concurrent retiming was requested this round; previous concurrent receipts remain historical.

Earlier receipts below are historical and superseded by this round where stated.

---

# Round 5 review fixes and launch receipt — 2026-10-29

Base: `19c03c32`. Production fix: `9443f04c7d19cea83b4b4ca169bf2296ff12e8d6`; final code/tests: `c5022f357f332e086a7fea624a83d68304a48793`. No push or deployment. All three round-4 review findings are addressed. **The 10-second solo wall target remains unmet.** The required completeness check exposes uncertain cwd evidence on this laptop and correctly restores lsof fallback rather than assuming freedom.

- P1: Every complete native cwd reply now stats its returned absolute path and compares device/inode with the cwd vnode's own `vi_stat` from that reply. Empty paths, missing paths, mismatches and stat failures return UNKNOWN for the census and use the existing fallback/refusal. This covers absolute-looking truncated kernel paths. Existing live/unknown refusal checks and lock placement remain.
- P2: The launch cache records T0 immediately before its first unfiltered ledger pass and reuses equal-key rows only when both mtime and ctime strictly precede T0 minus two seconds. The margin covers HFS/FAT timestamp granularity. Writes or replacement/inode reuse after T0 cannot collide with an eligible old row: their ctime falls inside the excluded recent interval. Recent rows are physically re-read even when their entire observed metadata key matches. Directory listing, readability, full metadata validation, independent returned values and invocation lifetime remain fresh as in round 4.
- P2: Native enumeration now runs in a daemon thread, joined for at most the existing 30-second cwd timeout or the caller's earlier deadline/timeout. This bounds a stalled `proc_pidinfo` or path stat, rather than checking time only between processes. Timeout yields UNKNOWN; a late read-only result cannot authorize a claim. The worker also checks its deadline between PIDs. The shared caller forwards its timeout/deadline; the chosen-seat fresh check uses the same bounded helper and existing lsof fallback. A blocked native call cannot be cancelled, so a daemon may remain until that call returns or the launcher exits; it neither owns claim authority nor changes seat state.

Verification used the prescribed absolute remote configuration and stable committed heads, with no matched-pair request. Request `c04b39b4c3ff4ee2bc581e10a83fbcde` on **`example-box-1.local` passed 83 checks** at `9443f04c` (24.46 seconds wrapper). That run exposed warnings when the stall-test fixture resumed and asserted against its follow-up BSD query. The test-only follow-up returns ESRCH after release; request `409cbc6d1d434d22b2e4afed87e4b682` on **`example-box-1.local` passed 37 focused checks without warnings** at `c5022f35` (2.71 seconds pytest, 4.27 seconds wrapper). Production code is identical between these heads.

The checks include injected valid-looking paths for a different existing directory, nonexistent and empty paths, stalled native calls under both relative timeout and absolute deadline, and a same-size in-place `complete` → `starting` rewrite with restored mtime and deliberately equal coarse metadata. Existing cache reuse of old rows, late-owner refusal, process-entry race, pressure lock-wait race, spawn fence, early filtering and lsof warning/refusal guards remain covered. Live native/lsof comparison now accepts the required conservative fallback when any cwd cannot be validated, and checks that the fallback reports the current process; complete native snapshots retain the stable-current-user pid/cwd comparison. The real child-in-descendant test verifies the actual fresh check through native or its required fallback.

Three effect-site mutations in an isolated scratch clone each made their test fail: bypassing vnode device/inode comparison accepted the wrong directory; removing the timestamp safety margin returned stale `complete` instead of `starting`; joining the stalled native worker without a timeout exceeded the elapsed-time guard (2.00 seconds versus a 0.8-second ceiling for a 0.04-second requested timeout). Mutations were restored. Self-review confirmed that incomplete or timed-out evidence cannot establish freedom, cache age is fixed at the first pass rather than moving between reads, and no safety check or ledger publication fence was removed. No dependency, public API, ledger format or schema changed.

Timing: five sequential solo launches per revision on the same laptop, `sample-workstation`, with the same isolated fixture and measurement boundaries as round 4: 8,297 historical rows plus setup/trial records, eight seats, three blocked branch owners, two ignored-file collisions and three reusable seats; real shell workers with supplied prompts, excluding native account selection. CPU is launcher self plus waited children, excluding detached runtime. Wall includes module import and runs through return from the launch CLI after `DISPATCH-LAUNCHED`; interpreter exit/receipt-write overhead is excluded. Setup and settling are excluded. Revisions ran sequentially under uncontrolled fleet load, so wall changes are observational, not a controlled A/B.

| Five-launch solo median | Base | Candidate |
|---|---:|---:|
| CPU seconds (headline) | 5.235 | 8.033 |
| Wall seconds (tripwire) | 17.149 | 23.013 |

| Trial | Base CPU / wall (s) | Candidate CPU / wall (s) |
|---|---:|---:|
| 1 | 6.812 / 29.400 | 8.138 / 26.114 |
| 2 | 5.235 / 17.244 | 6.818 / 16.388 |
| 3 | 5.382 / 15.312 | 6.696 / 14.409 |
| 4 | 5.190 / 13.707 | 8.033 / 23.013 |
| 5 | 5.192 / 17.149 | 8.680 / 36.281 |

Every launch succeeded, prepared one seat, ran two native snapshots, made two ownership `read_records` calls plus one independent pressure scan, computed two root identities and one journal path, and exported no dashboard inline. Both revisions reused all old ledger rows on the second ownership pass (zero parses). The baseline used no lsof calls; every candidate launch used two lsof fallbacks. A real process on this laptop retains a deleted cwd; statting its returned path fails, so the strengthened census must return UNKNOWN. This explains why the former native-only speed receipt is not an acceptance result for the safe implementation. No foreign process was changed to improve the measurement. Round 5 requested solo retiming; round-4 concurrent measurements below remain historical and do not establish round-5 concurrent performance. Controller review and deployment gates remain outstanding.

Earlier receipts below are historical and superseded by this round where stated.

---

# Round 4 launch receipt — 2026-10-29

Base: `96c98ac0`. Final code/tests: `e7a6a1465825bf2389b430bfef5259f068f8d8dc`. No push or deployment. **The 10-second solo wall target remains unmet under the observed laptop fleet load.** CPU improved 36.5%; wall improved 9.3%. These measurements do not establish normal-load acceptance.

Changes:

- Shared candidate census and the chosen seat's fresh check now use the same macOS libproc census, through stdlib ctypes. The chosen check canonicalizes both seat and cwd paths and includes descendants, including `/private/tmp` aliases. Its lock placement and live/unknown refusals are unchanged. Native unavailable/error/incomplete evidence falls back to the existing lsof query; unreadable own-user cwd evidence never establishes freedom. Exited processes and zombies have no cwd; inaccessible other-effective-uid processes are omitted as by unprivileged lsof. No dependency was added.
- Unfiltered ledger reads no longer perform the unused top-level state peek. Filtered callers retain it. The previous profile attributed 4.098 seconds to 16,720 `read_text` calls, versus 0.149 seconds JSON parsing and 0.144 seconds state peeking: file IO dominates.
- A launch-scoped parsed-row cache validates each file's device, inode, nanosecond mtime, nanosecond ctime and size on every read, and checks readability before reuse. Each pass still lists the directory freshly. Changed, replaced, new, removed and unreadable rows retain their original behavior. Only successfully parsed rows whose identity stayed unchanged across reading seed the cache; callers get independent deep copies. The context resets on exit and is absent outside launches. Ledger writers atomically replace individual JSON files; an append offset would be incorrect. There is no format or schema change.
- The first remaining ownership read feeds the selected-seat admission callback; the second feeds the final admitted worktree ownership check. Neither decision reuses a directory listing or unchecked row. A replacement published between them is read again and can refuse the launch. Pressure still reads independently under the capacity lock, preserving the pressure-during-lock-wait refusal. These checks run outside the ledger publication lock; the existing task-only spawn fence remains.
- Two round-3 review fixes are included: project-root memoization bypasses lexical `..` paths so symlink traversal retains the first probe's error behavior; an early ignored-collision probe error rejects that candidate and permits the next candidate, matching the existing locked check.

A read-only 8,360-row cache experiment measured first ordinary read CPU/wall 0.961/2.592 seconds; cache seeding 0.748/2.709; metadata validation plus deep-copy reuse 0.153/0.953. The final launch receipt below includes the implemented readability check and cache overhead; solo second passes parse zero rows, concurrent second passes parse only changed/new rows (0–2). A native smoke census returned 1,733 cwd rows in approximately 0.018 seconds.

Verification: the stable-head focused request `28e41b4df87949d5b812d5f058aa47e6` ran remotely on **`example-box-1.local`: 77 passed**, pytest 24.45 seconds, wrapper 26.02 seconds. Configuration was the prescribed absolute `/Users/me/Repos/goal-flight/.goal-flight/remote-ci.json`; no matched-pair request was used. It covers live current-user libproc/lsof equivalence, real child occupancy in a seat descendant, incomplete native evidence and lsof fallback, legacy lsof warning/refusal parsing, metadata replacement/deletion/corruption/readability/cache-lifetime guards, real-admission cache call counts, late-owner replacement refusal, chosen-seat process-entry race, pressure lock-wait race, spawn fence, early candidate filtering and both review fixes. The earlier stable `c92fd5ca` request `d7b9386870e243e7b03b420c321edff7` passed 63 checks on `example-box-2`; the final 77-check receipt supersedes it. State is isolated by the remote runner. The controller still performs independent review and its deployment family gate.

Effect-site mutation proofs ran in a scratch clone with isolated state and bounded individual pytest invocations. Restricting native matching to the seat root makes the real descendant-child test fail; bypassing metadata comparison makes the changed-owner refusal fail; disabling the launch cache makes the actual launch guard fail with `[1, 1]` reads rather than `[1, 0]`. All three mutations were restored. Self-review confirmed that the cache never stores unknown evidence, and the native path never authorizes a claim after incomplete evidence. No safety check, publication fence or lock-time freshness check was removed.

Timing: same laptop, hostname `sample-workstation`, five solo launches and five successful batches of three concurrent launchers per revision. The isolated fixture contains 8,297 historical rows plus setup/measurement records, eight seats, three blocked branch owners, two ignored-file collisions and three reusable seats. Supplied prompts launch real shell workers; native account selection is excluded. Eight capacity slots and the existing RAM fixture prevent sandbox RAM fallback from serializing admission. Setup and settling are excluded. CPU includes launcher self and waited children, excluding detached worker/sidecar runtime. Wall spans startup/module import through return from the launch CLI immediately after `DISPATCH-LAUNCHED`; interpreter exit and receipt-write overhead are excluded. Revisions ran sequentially and fleet load was uncontrolled, so these are observational laptop receipts, not the controller's controlled A/B.

| Five-trial median | Base CPU (s) | Candidate CPU (s) | Base wall (s) | Candidate wall (s) |
|---|---:|---:|---:|---:|
| Solo launch | 6.907 | 4.384 | 15.177 | 13.773 |
| Three-launch batch (summed CPU; last CLI return wall) | 23.606 | 14.024 | 26.228 | 15.333 |

Across the fifteen individual concurrent launches, CPU medians were 8.003 → 4.669 seconds and wall medians 24.100 → 14.065 seconds.

| Measured successful solo-path calls | Base | Candidate |
|---|---:|---:|
| Ledger `read_records` | 2 | 2 |
| Rows parsed in second ownership pass | all | 0 |
| Pressure history scan | 1 | 1 |
| Shared candidate census | 1 | 1 |
| Fresh chosen-seat check | 1 | 1 |
| Native process census | 0 | 2 |
| lsof queries | 2 | 0 |
| Seat preparation | 1 | 1 |
| Root Git probes (project + selected checkout) | 2 | 2 |
| Journal pathname computation | 1 | 1 |
| Inline dashboard export | 0 | 0 |

All successful concurrent launches also prepared one seat, with the same census/fresh-check/export counts. One launch in the baseline's original fifth concurrent batch refused the existing zero-wait allocation lock (exit 2). That whole batch was excluded from successful-batch medians, and one replacement three-launch batch ran with unchanged parameters. This refusal is not hidden as a launch success; its failure path retains the existing terminal dashboard publication. Candidate batches had no launch refusals.

Raw solo CPU / wall seconds:

| Trial | Base | Candidate |
|---|---:|---:|
| 1 | 11.715 / 24.691 | 4.842 / 13.631 |
| 2 | 6.061 / 13.152 | 4.321 / 13.773 |
| 3 | 5.910 / 13.315 | 4.384 / 10.725 |
| 4 | 6.907 / 15.177 | 4.266 / 14.372 |
| 5 | 11.129 / 22.914 | 4.911 / 26.098 |

Raw successful three-launch batches, summed CPU / maximum wall seconds:

| Batch | Base | Candidate |
|---|---:|---:|
| 1 | 23.606 / 27.891 | 15.067 / 22.019 |
| 2 | 33.432 / 25.626 | 14.024 / 13.200 |
| 3 | 18.488 / 20.539 | 13.566 / 14.065 |
| 4 | 34.437 / 36.082 | 13.818 / 15.333 |
| 5 (base replacement) | 21.140 / 26.228 | 14.720 / 21.649 |

A separate candidate diagnostic profile, excluded from medians, measured both native cwd snapshots together at 0.041 seconds. The two fresh ownership reads totaled 8.831 seconds under the profiler, including fresh metadata validation and first-pass IO; the unchanged pressure-history read took 3.677 seconds. Across the launch, 16,903 `read_text` calls totaled 4.948 seconds, 25,540 stat calls 3.747 seconds, JSON decoding 0.189 seconds and deep copies 0.442 seconds; unused top-level state peeks were absent. It retained one preparation, two root probes and one journal computation. Remaining history IO and uncontrolled scheduling exceed the wall tripwire; no further optimization or acceptance pass is claimed.

Earlier receipts below are historical and superseded by this round where stated.

---

# Round 3 launch receipt — 2026-10-29

Base: `29814c79`. Candidate code/tests: `30c3854699a10de21dc070aa2cf21e78f374343a`. No push or deployment.

The post-deploy profile was read with `pstats`. Six calls entered `_prepare_claimed_seat_locked`, but only one reached `_prepare_seat_checkout`. Only three reached the admission callback and the targeted cwd query; three failed holder validation first. Three reached `_refuse_ignored_tree_collisions`, but only one reached quarantine precheck: the other two stopped on ignored-path collisions. These are pre-existing rejection checks, not failed checkout operations. The isolated timing fixture reproduces six preparation entries, three full censuses, three targeted queries, and four ledger scans on the baseline solo path.

Changes:

- Candidate filtering now calls the existing full holder validator before preparation, covering the durable branch owner as well as the lock metadata owner. It uses the acquisition's shared full census. It also calls the existing ignored-tree collision check before preparation. The selected seat still repeats its checks under the seat and path locks, including its fresh targeted cwd query and all preservation, checkout, and quarantine checks. A rejection requiring actual preparation or callbacks still invalidates the full census; a pure filtering refusal does not.
- Successful project-root resolution is memoized during one dispatcher launch invocation, by absolute input and Git environment. Failed probes retain the original read-returns-None / write-raises behavior and are not cached. The next invocation resolves again. No cache is enabled for drain or other non-launch commands.
- Journal naming reuses one resolved pathname per canonical root and store/journal environment during that invocation. The cache sits at the existing resolved-root helper so both journal naming callers benefit. Database reads, integrity checks, inode/restore handling, and lifecycle evidence stay fresh.
- No ledger scan or chosen-seat fresh check was removed. Fewer rejected preparation attempts avoid their callback ledger scans and targeted cwd queries. The final admitted ownership check remains fresh.

Checks in isolated scratch clones with isolated state and `GOALFLIGHT_CAPACITY_CONF=/dev/null`:

- Initial combined focused run: 13 passed in 67.33 seconds, including round-2 process-entry races, pressure lock-wait race, late-starting-owner refusal, census reuse, and task/prompt spawn fences.
- Corrected filter fixture: 2 passed in 28.84 seconds. The ignored collision fixture now places both candidate heads away from the requested base so exact-head ordering cannot bypass the earlier colliding candidate.
- Final launch memoization and first-error/lifetime guards: 2 passed in 9.54 seconds.
- Mutation proofs: removing the early filters makes both filter guards fail because rejected candidates enter preparation. Disabling project-root caching makes the effect-site launch guard fail on repeated Git probes. Disabling journal-path caching makes it fail on repeated pathname computations. Mutations existed only in scratch.
- Self-review: early filters only reject; they never authorize destructive work. The chosen-seat validation and fresh cwd query remain under their existing locks. Cached values are path identities only, never occupancy, liveness, quota, database contents, or publication authority. No dependency, public API, schema, or wire format changed.

Remote focused verification: **13 passed on `example-box-1.local`**, pytest 11.63 s, request `0cb84e08e4694aab8ac03dc29b6dbd6b`. Head `30c38546`, snapshot `2534ed7e0bda54073eb943f098f253abfa7cd29e`; the dirty snapshot adds this receipt only, with identical code/tests. A previous focused request on `example-box-3.local` passed 12 and failed the unpinned descendant race because finish timestamps sometimes preferred the second seat before the intended interleaving. The race fixture now uses deterministic old terminal timestamps; the corrected Studio run covers all four interleavings.

Broader remote verification is **RED: 608 passed, 20 failed** on `example-box-1.local`, corrected eight-module request `5f59148f5f0d4af2b6dc7821b6a9dbed` via the prescribed wrapper. All twenty failures are account-resolution seam tests; baseline equivalence has not been established. This earlier request covers `dfe4991b`, preceding the final filter-cache and deterministic-fixture refinements. It is not a final-code green suite claim. The first request `31a79c19018f4dd087d60fff851a12f7` exited 4 on `example-box-1.local` because this worker named two nonexistent modules; it ran no tests and provides no verification. The corrected request names the existing task-store, task-nudge, journal-reader and journal-isolation modules alongside dispatch/worktree/resume seams. The controller still reviews and gates before deployment.

Timing receipt: five solo launches and five batches of three concurrent launchers per revision completed on the same laptop, hostname `sample-workstation`. The fixture has 8,297 historical rows, eight existing seats, three blocked branch owners, two ignored-file collisions and three reusable seats. It uses supplied prompts and real shell workers; native account selection is excluded. Eight capacity slots and the established RAM fixture prevent the sandbox RAM fallback cap from serializing admission. Setup, warmup, and fixture settling are excluded from measured launch time. CPU includes self and waited-for children, excluding detached sidecar runtime. Wall spans launcher startup through return immediately after `DISPATCH-LAUNCHED`; interpreter exit and receipt-write overhead are negligible. The root module import is pinned to each clone; baseline root-module bytes were verified identical to the deployed version used by the earliest trials. Fleet load is uncontrolled, so CPU is the primary comparison and wall remains the tripwire.

**The 10-second wall target is not met in this fixture under the observed fleet load.** Solo CPU fell 62.6% and wall fell 74.5%. CPU remains the headline; the baseline measured 62 seconds wall here versus the supplied approximately 24-second laptop observation, so the box was substantially slower during these receipts. That does not establish a pass under normal load.

| Five-trial median | Base CPU (s) | Candidate CPU (s) | Base wall (s) | Candidate wall (s) |
|---|---:|---:|---:|---:|
| Solo launch | 17.167 | 6.418 | 62.080 | 15.809 |
| Three-launch batch (summed CPU; last CLI exit wall) | 30.128 | 21.235 | 51.282 | 32.279 |

Across the fifteen individual concurrent launches, CPU medians were 10.928 → 7.137 seconds and wall medians 43.177 → 28.768 seconds.

| Measured solo-path calls | Base | Candidate |
|---|---:|---:|
| `_prepare_claimed_seat` | 6 | 1 |
| Root Git probes | 25 | 2 |
| Journal pathname computations | 11 | 1 |
| Ledger `read_records` | 4 | 2 |
| Pressure history scan | 1 | 1 |
| Full cwd census | 3 | 1 |
| Targeted cwd check | 3 | 1 |
| Inline dashboard export | 0 | 0 |

The two candidate root probes are distinct inputs: the project checkout and the selected worktree. Each resolves once; journal naming shares the canonical root. Every candidate launch, including the concurrent trials, prepared one seat and performed one fresh targeted cwd query. Baseline concurrent preparation entries ranged from four to six as locked candidates were skipped.

Raw solo CPU / wall seconds:

| Trial | Base | Candidate |
|---|---:|---:|
| 1 | 16.794 / 51.443 | 6.993 / 17.938 |
| 2 | 15.926 / 62.080 | 6.744 / 16.125 |
| 3 | 17.247 / 64.583 | 6.386 / 15.809 |
| 4 | 17.862 / 74.075 | 6.418 / 13.843 |
| 5 | 17.167 / 56.750 | 6.338 / 11.375 |

Raw three-launch batches, summed CPU / maximum wall seconds:

| Batch | Base | Candidate |
|---|---:|---:|
| 1 | 39.427 / 64.256 | 24.733 / 37.170 |
| 2 | 30.128 / 47.137 | 20.199 / 23.210 |
| 3 | 27.922 / 42.866 | 21.235 / 32.279 |
| 4 | 30.343 / 51.282 | 20.200 / 24.759 |
| 5 | 29.109 / 55.016 | 25.262 / 37.453 |

A separate diagnostic candidate profile (excluded from the receipt medians) confirms one preparation and one checkout. Its two cwd queries total 6.588 seconds; the two fresh ledger reads total 4.755 seconds. Those checks alone exceed ten seconds under this observed load. The remaining ownership reads are the selected-seat callback and final admission check retained by round 2; no admission-time history snapshot was reintroduced. Further reducing history cost while preserving new/changed/nameless-owner refusals needs a fresh bounded ownership lookup mechanism, which is outside these surgical memo/filter changes and may require a ledger/index schema decision. No such index or compatibility layer was added.

The prescribed matched-pair command against `29814c79` has been submitted for this round and is pending. The existing runner's prior refusal is documented in the historical receipts. The broader eight-module candidate request is red as detailed above. The controller must review the commits and perform the deployment gate.

Earlier receipts below are historical and superseded by this round where stated.

---

# Round 2 safety and performance receipt — 2026-10-28

Base: `196b3219`. Final code: `918b490b3f3a62ead142f3e92f171303dc34c8d8`. No push or deployment.

**Performance acceptance remains unmet.** The safety fixes restore fresh evidence, but pinned reclaims make three ownership scans plus one pressure scan and exceed the 15-second wall tripwire. The in-place launch guard permits two ownership reads and one pressure scan; it does not establish that budget for pooled reclaims. Further optimization needs a decision about how to obtain fresh, narrow ownership evidence without a new index or weakening the current refusals. No such mechanism or schema was added.

Changes against the round-1 base:

- Keep the shared successful full cwd census for candidate filtering. Before resetting an existing chosen seat, query only that checkout and descendants with `lsof -a -d cwd +D <seat>` after the admission callback and before checkout/quarantine mutation. Existing attach/resume claims also check before recording the occupant. Seat flock and path lock are held; the global allocation lock is released. A newly occupied candidate is skipped and the next candidate is checked freshly. Unknown evidence refuses. This closes the stale filtering snapshot window without repeating the full census for every candidate.
- Sample rate pressure after acquiring `capacity.lock`, so a hard stop published during lock waiting participates in admission. There is one pressure scan per attempt. This capacity lock is distinct from the ledger publication lock.
- Delete the admission-to-occupancy ledger cache and its now-unused capacity snapshot fields. Occupancy reads fresh rows at each existing check, including after waits. A `starting` row published after admission therefore retains its owning claim even when the path flock is free. Listing `runs.d` alone was insufficient.
- Exercise real admission in the launch counter test and count both `read_records` and `goalflight_rate_pressure.collect_records`. The task launch regression checks that the actual spawn guard runs under the ledger supersession fence; prompt-only spawning remains outside it.

Verification in isolated scratch clones and isolated state (`GOALFLIGHT_CAPACITY_CONF=/dev/null`):

- Four real-process cwd interleavings pass: root/descendant cwd, pinned refusal/unpinned fallback. Existing census-reuse and lock-wait pressure regression plus the launch guard also pass: 7 checks in 50.39 s.
- Final combined run against `918b490b`: **15 passed in 109.08 s**. It includes all four cwd interleavings, census reuse, the pressure race, the real-admission scan guard, the late-starting owner refusal, both task/prompt spawn fence cases, and five existing resume census parser cases.
- Mutation: bypassing the fresh claim check makes both initial cwd interleavings fail (seat wrongly claimed). Moving pressure sampling before `StateLock` makes the hard-stop regression fail (admission wrongly allows). Restoring the old occupancy cache makes the late-`starting` regression fail. Removing the task spawn fence makes its effect-site regression fail. Mutations existed only in scratch.
- Self-review: fresh claim checks precede destructive operations and retain existing unknown/refusal handling. The full census parser keeps its original nonzero-exit diagnostic. Targeted `lsof +D` may exit 1 while reporting valid cwd rows; those rows are parsed so a positive occupant is rejected. Full-census nonzero output remains unknown. No dashboard export was reintroduced, and the new cwd/ownership reads run outside the ledger publication lock.
- Final remote request `3449ee97ef4745b59ba7f05e51efe14a` is pending: six dispatch/worktree/capacity/rate/quota modules plus the existing resume census cases. No Studio hostname or green suite receipt is available yet. The earlier `c5d22c5d112a4c84905d737da7870969` request tests the intermediate `ff7266fa` and is also pending. Superseded requests `83cc0c2abfb446c5866c6d5aff50bc8e` and `9a0eec94aed44e71bbcc84fb9d8487d6` were cancelled through the CI queue marker. The controller still needs the family A/B gate before deployment.
- An optional `ps` diagnostic was sandbox-denied; it was not retried.

Timing: same laptop, hostname `sample-workstation`, unprofiled. Five sequential pinned reclaims and one three-concurrent-launcher batch per revision. CPU is launcher self plus waited children; detached worker/sidecar runtime is excluded. Wall spans interpreter startup through launch return after `DISPATCH-LAUNCHED`. The small real Git fixture has 8,297 historical rows and a supplied prompt with a real shell worker. Native account selection is excluded. Eight admission slots and the existing test RAM fixture avoid the sandbox RAM cap of one worker. Three warmup launches create the seats first. Completed synthetic worker identities are settled in the isolated fixture before reclaims; live state is untouched. Fleet load was not controlled and batches were sequential, so these are laptop receipts, not a controlled Studio A/B.

| Revision | Sequential CPU median (s) | Sequential wall median (s) | Concurrent CPU median (s) | Concurrent wall median (s) |
|---|---:|---:|---:|---:|
| 196b3219 | 4.348 | 14.365 | 4.185 | 13.839 |
| ff7266fa (before ledger cache removal) | 8.523 | 17.429 | 6.857 | 17.035 |
| 918b490b (all safety fixes) | 10.848 | 22.969 | 9.963 | 26.970 |

Measured per-launch counts (every successful final reclaim):

| Counter | 196b3219 | 918b490b |
|---|---:|---:|
| Ledger `read_records` | 1 | 3 |
| Pressure `collect_records` | 1 (source; baseline timing wrapper did not count it) | 1 (counted) |
| Full cwd census | 1 | 1 |
| Chosen-seat cwd query | 0 | 1 |
| Checkout preparations | 1 | 1 |
| Inline dashboard exports | 0 | 0 |

Raw base/final CPU / wall seconds:

| Batch | Trial | Base | Final |
|---|---:|---:|---:|
| candidate | 1 | 4.348 / 14.326 | 11.145 / 25.876 |
| candidate | 2 | 4.272 / 13.838 | 10.627 / 19.586 |
| candidate | 3 | 4.299 / 14.365 | 10.870 / 22.969 |
| candidate | 4 | 5.169 / 20.312 | 10.848 / 24.131 |
| candidate | 5 | 4.621 / 17.249 | 10.437 / 20.241 |
| candidate-concurrent | 1 | 4.483 / 14.501 | 9.963 / 26.970 |
| candidate-concurrent | 2 | 4.149 / 13.839 | 9.874 / 27.684 |
| candidate-concurrent | 3 | 4.185 / 13.486 | 10.097 / 26.673 |

The following round-1 receipt is historical. Its pressure-outside-lock and shared-ledger-snapshot descriptions are superseded above. Its remote failures are not new round-2 results.

---

# Dispatch launch performance receipt — 2026-10-28

Base: `0826a8eb`. Candidate implementation: `9a1d5c45607c78e868ccfd4d194f445cc56b4746`. No push or deployment.

**Verification blocked:** the required Remote CI matched-pair command was refused with `command requests cannot include test selection fields` (request `aeffda1b1080491cb44a6d7cd9ebed12`, exit 69). No matched-pair result exists. The dispatch contract requires stopping after this refusal.

Latest 20-module verification request: `a98a033a69af46329268003c8bea8d46`. Its receipt was pending when this handoff was written. An earlier seven-module run on `example-box-1.local` reported 162 passed and 20 failed; failures were account-seam tests, including unavailable/stale seatd account evidence. Their baseline equivalence has not been established, so this is not a green verification claim.

The requested four changes are committed:

- A successful cwd census is reused across candidate validation under the existing seat/path lock discipline. Holder identity, branch ownership, and both locks remain fresh for the chosen seat. UNKNOWN retains the existing retry. A preparation/callback refusal invalidates the census before choosing another seat; the existing freshness regression passes.
- Launch uses the existing detached dashboard refresher. Source inspection found no launch dependency on its exported data. Terminal/foreground completion exports remain.
- Admission rate-pressure and subsequent occupancy share one authoritative ledger snapshot. Every admission retry rereads pressure evidence; unreadable reads clear the snapshot. Cached occupancy still probes directory accessibility and fails closed. Project-root resolution runs outside the publication lock; pressure collection runs outside the capacity lock. Prompt-only Bash spawns reuse the existing ACP task-specific spawn fence; task supersession remains fenced.
- Known nonterminal/live/unknown holders are rejected before checkout preparation. Full chosen-seat validation and checkout preservation checks remain. A candidate rejected during locked cwd validation is never checked out.

The remaining fixed startup cost was measured at 9.2 seconds for three daemon handoffs. The existing spawn implementation now lives in `scripts/goalflight_daemon_spawn.py`; fd validation was moved, without duplication, to `goalflight_dispatch_paths.py` and remains exported from the pool. Worker/watcher/caffeinate use the same handoff format, reparenting, redaction readiness handshake, tail flock, and descriptor checks. The legacy private dispatcher entry still works. No external dependency, public call signature, or wire format changed.

Counters and guards:

| Measurement | Before | After |
|---|---:|---:|
| Profile: ledger `read_records` | 10 | 0 on normal admitted launch; pressure collector supplies one snapshot |
| Measured fixture: `read_records` | 6 | 0 |
| Inline dashboard export | 5 | 0 |
| Census across three dead candidates, two cwd-retained | one per candidate previously | 1 |
| Checkout preparation with an earlier preferred live holder | 2 before | 1 |

Four original new guards failed on the base and passed on the candidate before the later helper extraction. Focused final admission/spawn-fence checks: 5 passed; existing census-freshness plus census-reuse/early-rejection checks: 3 passed; daemon/redaction handoff checks after extraction: 4 passed. The latter includes successful descriptor inheritance with dispatcher/pool/ledger/journal imports deliberately blocked. `git diff --check` passed. These focused checks ran only in isolated scratch clones with temporary state and `GOALFLIGHT_CAPACITY_CONF=/dev/null`.

Timing used the same laptop (`sample-workstation`) for five sequential launches per revision and a batch of three concurrent launches per revision. CPU includes launcher self user/system time and waited-for children; detached sidecar runtime after handoff is excluded. Wall time spans interpreter startup through launch return, which immediately follows `DISPATCH-LAUNCHED`. Timings are unprofiled.

The fixture uses a provided prompt and a real shell worker on a fresh small Git pool. Native account selection/backend execution is excluded. It contains 8,297 synthetic historical ledger rows: the supplied profile shows 8,297 rows in the pressure scan, and read-only inventory found 8,490 live ledger files during this task. The brief's approximately 94k figure is not the per-scan count in that profile. A separate 94,000-row stress baseline exceeded its 240-second bound; it is not included below. An initial fixture with rows outside `runs.d` was discarded entirely.

| Batch | Base CPU median (s) | Candidate CPU median (s) | Base wall median (s) | Candidate wall median (s) |
|---|---:|---:|---:|---:|
| Five sequential launches | 9.228 | 3.153 | 49.662 | 8.830 |
| Three concurrent launchers | 10.906 | 3.737 | 71.349 | 30.995 |

The sequential candidate meets the 15-second tripwire in this fixture. Concurrent results include deliberate capacity waiting: the sandbox RAM probe is unavailable, so unchanged capacity safety limits admission to one worker, causing `machine_worker_cap` waits. A second comparison using the existing capacity-test RAM fixture and eight admission slots was still running when required verification was refused; do not treat it as completed evidence.

Raw completed launch measurements (CPU / wall seconds):

| Batch | Trial 1 | Trial 2 | Trial 3 | Trial 4 | Trial 5 |
|---|---|---|---|---|---|
| base | 9.482 / 49.707 | 9.228 / 49.662 | 8.796 / 42.827 | 9.107 / 46.526 | 9.624 / 55.579 |
| candidate | 3.026 / 8.830 | 3.232 / 8.773 | 3.372 / 9.770 | 3.153 / 9.404 | 3.033 / 8.595 |
| base-concurrent | 10.906 / 71.349 | 9.020 / 42.792 | 11.815 / 106.139 | — | — |
| candidate-concurrent | 4.533 / 50.147 | 3.737 / 30.995 | 2.828 / 9.771 | — | — |

The original profile was read with `pstats`, and the remaining handoff startup cost was confirmed with a new profile before extraction. The 20-module final request includes dispatch/worktree pools, occupancy, dashboard export, account seams, ledger lifecycle, capacity/rate pressure/quota, task redispatch/withdrawal, output redaction, and module resolution. The controller still needs to review these commits, resolve the Remote CI matched-pair validation refusal, inspect the pending receipts, and perform the required family A/B before deployment.

An attempted signal-based cancellation of an earlier CI wrapper was denied by the sandbox. Its own queue cancellation marker was used instead, and the returned receipts confirmed cancellation and lease release. No production state was edited. The abandoned stress fixture was settled only after its worker was proven exited and its COMPLETE marker was read.
