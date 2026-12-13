# Bootstrap tree sweep: held proofs (design)

Status: approved 2026-12-12. Follows `2026-12-12-hot-object-repair-write-hold-design.md`.

## Intent

The bootstrap pool's own ErrorTree and UnackedCommits nodes are written untracked, so the bootstrap tree sweep
(repair-process 10.1) is the only repair a bootstrap store gets for them, and it never proves. A hot node therefore
stays behind on a store for as long as it is written. Hot nodes are a common case, not an exceptional one: a hot object
of the bootstrap pool that a store keeps failing to apply is re-marked on every failure, and each mark rewrites the
object's ErrorTree entry, so its node is as hot as the object. The write hold fix must reach these nodes regardless of
what a stability run shows.

## Goals, non-goals

- Goal: a sweep pass whose reconcile of a node is deferred by a lock catches the store up on that node in the same
  pass, through the existing held attempt (repair-process 8.4).
- Non-goal: starting catch-up sooner than the sweep schedule (60 s interval, jittered up to 75 s). Same as the entry
  scan's first-scan wait.
- Anti-goal: an unheld proof in the sweep. It would collide with marker traffic, the reason the sweep has no proofs
  today.

## Approaches

1. **Held attempt in the sweep, no counted fallback (chosen).** The hold keeps new marker writes from voting and drains
   those in flight, which removes the collision that kept proofs out of the sweep.
2. Held attempt plus the counted proof after `proofAfterDeferrals` passes: rejected, the counted proof holds nothing
   and collides with marker traffic.
3. Track writes to the bootstrap trees: rejected, the marks would land in the same trees (recursion); this is why
   `limitTracking` exists.

## Design

- `StoreRepairer.repairUpdate`'s `allowProof` splits into two flags: `mayHold` (run `heldAttempt` when the first
  reconcile is lock-deferred and `writeHold.enabled`) and `mayCountProofs` (narrowing to deferred keys, `awaitSettle`
  after stale passes, the counted proof, stale warnings: everything else `allowProof` gates today). The entry scan
  passes both; the sweep passes `mayHold` only.
- `heldAttempt` is unchanged: it already reads the whole object (`only = None`), uses the caller's minimum timestamp
  (`HLCTimestamp.Zero` for the sweep) and sets `awaitSettle`.
- A failed held attempt leaves the node for the next sweep, as a deferred node is left today.
- Added after the final review: the sweep holds only when the store's copy differs from the read on a deferred part
  (`HoldWhen.Behind`). Every bootstrap store sweeps every node, and a lock-deferred read alone says nothing about the
  store being behind; without this, every store current on a hot node would hold it every sweep.
- The proofs are untracked repair transactions, so they write no marks. A held marker batch waits at most one hold
  (`WriteHoldPolicy.limit`, 2 s) and retries as any writer does.

## Builder's calls

- Flag names and whether to use two booleans or a small enum.
- Tests in `StoreRepairerSuite`: a lock-deferred sweep node completes in one sweep through a held attempt; the sweep
  never runs the counted proof (with holds disabled or the attempt failing, many sweeps prove nothing).
- Docs: repair-process 8.4 (residual), 10.1, 13, 14; `server/repair/CLAUDE.md`; Todo.txt item 4.
