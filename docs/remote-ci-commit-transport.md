# Remote CI commit transport, Phase 1

Phase 1 keeps the bundle transport as the automatic fallback. The opt-in path
pushes clean commits to the Studio's existing per-project mirror, then prepares
one copy-on-write lease checkout for each job.

## Node features that need Git objects or history

- **Matched pairs:** the base lease ref points to the base commit and the
  candidate lease ref points to the candidate commit. The base also pushes the
  candidate commit to its existing lease pin before overlaying candidate tests.
- **Receipts that cite SHAs:** the existing result records the requested SHA;
  the lease-bound job ref keeps its objects available through the run. The tree
  gate checks identity before tests start, and release removes the ref.
- **Git-based test selection and tests running Git:** each lease checkout keeps
  Git metadata and the commit graph reachable from its ref.

## Phase 1 flow

1. Dirty snapshots use today's bundle path before any push. For clean commits,
   reserve `refs/goalflight/jobs/<lease-id>` only when the project mirror exists.
2. Stream the arm's own commit over the configured SSH route. A base arm also
   pushes its candidate test overlay to the existing lease candidate pin.
3. Clone the Studio's existing base checkout with `cp -c -R`, detach at the
   arm's commit, and compare `git write-tree` to that commit's tree. Refuse with
   a fixed code on mismatch. The verified clone becomes the lease checkout.
4. Keep results and lease state outside the clone. Remove the clone and job
   ref when the job ends; lease-bound cleanup removes abandoned clones and GC
   retains job refs only while their lease is live.

The path falls back to the current bundle flow when disabled, when the mirror
or base is missing, when push or tree verification fails, or when the node
lacks support. Resident tickets, dirty snapshots, and project profiles with
base overlays or sibling links also keep the current bundle flow. The switch
must stay off until every daemon runs this helper. Phase 1 does not refresh
bases per train, keep two bases, choose a nearest base, or report divergence.
