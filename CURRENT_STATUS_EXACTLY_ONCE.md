# Current Status: Exactly-Once Guarantee in Delta Flink Sink

## What Was Fixed

Three bugs were identified and fixed in branch `fixed_exactly_once_in_pr_5472`.

### Bug 1 — `firstCommit` flag in `DeltaGlobalCommitter`

**Old code:** Had `private transient boolean firstCommit = true`. The deduplication condition was
`if (!this.firstCommit || txnVersion < 0)` — deduplication only ran on the very first `commit()`
call of a given committer instance. After that, `firstCommit` was set to `false`, permanently
disabling deduplication for all subsequent calls on the same instance.

**Fix:** Removed the `firstCommit` field entirely. The new condition is `if (lastCommittedTableVersion.get() < 0)` — deduplication now runs on every `commit()` call whenever `txnVersion(appId) >= 0`.

**Location:** `connectors/flink/src/main/java/io/delta/flink/sink/internal/committer/DeltaGlobalCommitter.java`

---

### Bug 2 — `appId` not persisted in Flink state

**Old code:** `DeltaSinkInternal` did not implement `SupportsWriterState`. Flink never called
`snapshotState()` / `restoreWriter()` on the writer, so on job recovery a fresh UUID was generated
for `appId`. A fresh `appId` means `txnVersion(freshAppId) == -1 < 0`, which causes the
"normal run" code path (no deduplication), re-committing already-written files.

**Fix:**
- `DeltaSinkInternal` now implements `SupportsWriterState<IN, DeltaWriterBucketState>` and adds
  `restoreWriter(WriterInitContext, Collection<DeltaWriterBucketState>)`.
- `DeltaWriter` now implements `StatefulSinkWriter<IN, DeltaWriterBucketState>` with a corrected
  `snapshotState(long checkpointId)` signature.
- As a result, Flink preserves and restores the `appId` across savepoint/checkpoint restores.

**Locations:** `connectors/flink/src/main/java/io/delta/flink/sink/internal/DeltaSinkInternal.java`,
`connectors/flink/src/main/java/io/delta/flink/sink/internal/writer/DeltaWriter.java`

---

### Bug 3 — Over-aggressive deduplication in `DeltaGlobalCommitter` (at-least-once)

**Old code:** `deduplicateFiles()` removed any `AddFile` whose path appeared anywhere in the Delta
log since `txnVersion`, regardless of which `appId` committed it. A concurrent writer (different
`appId`) writing a file with the same path would cause our own file to be silently dropped from
the commit — an at-least-once violation.

**Fix:** `deduplicateFiles()` now accepts an `appId` parameter and only removes files from the
commit map when the Delta Log version being scanned contains a `SetTransaction` matching **our
own `appId`**. Versions committed by other writers are skipped entirely.

**Location:** `connectors/flink/src/main/java/io/delta/flink/sink/internal/committer/DeltaGlobalCommitter.java`

---

## Investigated but NOT Bugs

The following items were investigated during this work and confirmed to be correct:

- **Inactive bucket removal in `DeltaWriter.prepareCommit()`:** `isActive()` returns `true` when
  `deltaInProgressPart != null || pendingFiles.size() > 0`. A bucket is only removed when it is
  completely empty — no in-progress file and no pending files. No data can be lost.

- **`createWriter()` uses empty state:** `createWriter()` is only called on a fresh job start
  (no prior checkpoint). Flink calls `restoreWriter()` instead on recovery, which correctly
  receives the restored states. This is the intended Flink 2.0 `SupportsWriterState` contract.

- **`checkpointId` from `context.getRestoredCheckpointId().orElse(1L)`:** This is the standard
  Flink pattern. On fresh start it defaults to 1; on recovery it returns the actual checkpoint ID
  that was restored from. No gap or correctness issue.

## Tests Written

Seven tests exist in
`connectors/flink/src/test/java/io/delta/flink/sink/internal/committer/ExactlyOnceViolationTest.java`.
All 7 pass. Here is what each "PASS" actually means.

| # | Test | Assertion | PASS means |
|---|------|-----------|------------|
| 1 | `testBug1_secondCommitOnSameInstanceBypassesDedup` | Delta table version did NOT advance on the 2nd recovery commit on the same committer instance | Fix for Bug 1 works correctly |
| 2 | `testBug2_deltaSinkInternalDoesNotImplementSupportsWriterState` | `DeltaSinkInternal instanceof SupportsWriterState` is `true` | Fix for Bug 2 is structurally in place |
| 3 | `testFreshAppIdBypassesDeduplication_demonstratesExactlyOnceViolation` | Delta table version DID advance; same file paths appear in more than one Delta Log version | The Bug 2 violation mechanism IS real and observable |
| 4 | `testManyRecoveryCommitsOnSameInstance_allDeduplicated` | Delta table version did NOT advance on any of 5 consecutive recovery commits on the same instance | Fix for Bug 1 holds across N > 2 calls |
| 5 | `testPartialDeduplication_newFilesCommitted_alreadyCommittedFilesFiltered` | Checkpoint-1 files appear in exactly 1 version; checkpoint-2 files appear in exactly 1 version | Partial deduplication is correct: no duplicates, no data loss |
| 6 | `testWriterBucketStatePreservesAppId_requiredForDeduplicationCorrectness` | `DeltaWriterBucketState.getAppId()` returns the exact value it was constructed with | The state carrier contract that underpins Bug 2's fix holds |
| 7 | `testAtLeastOnceGuaranteeHolds_concurrentWriterPathCollisionDoesNotCauseDataLoss` | Delta table version DID advance after checkpoint-2 commit; colliding paths appear in exactly 2 versions (Y's commit AND our ckpt-2) | The at-least-once fix is in place: concurrent writer paths no longer shadow our files |

---

## Test 3 Needs Special Attention

Test 3 deliberately uses a **fresh `appId`** (bypassing the `SupportsWriterState` fix) and its
assertions are *"the violation occurred"*. Therefore:

- **PASS = the bug mechanism is real and observable**, not that correctness is proven.
- It is a **characterization test for the bug**, demonstrating what happens when the fix is not
  in effect (e.g., if `SupportsWriterState` were removed).

---

## Test 7 — At-Least-Once Fix (Regression Test)

Test 7 is a **regression test** confirming that the at-least-once vulnerability in
`DeltaGlobalCommitter.deduplicateFiles()` has been fixed.

**The fix** (applied to `DeltaGlobalCommitter.java`): before removing any `AddFile` from the
commit map, `deduplicateFiles()` now checks whether the version being scanned was committed by
**our own `appId`** (i.e. the version contains a `SetTransaction` whose `appId` matches the
Flink job's `appId`).  Versions written by concurrent writers with a different `appId` are
skipped entirely.

**PASS = the fix is in place**: the Delta table version advances after the checkpoint-2 commit,
and the colliding file paths appear in two Delta versions — one written by the concurrent writer
(V2) and one written by our ckpt-2 (V3).  Data is no longer lost.

**Previously** (before the fix): test 7 was a characterization test that asserted the violation
IS observable (version did NOT advance).  After the fix the assertions were inverted to assert
the correct behaviour.

---

## What the Test Suite Proves

Tests 1, 2, 4, 5, 6, and 7 together prove that **both the exactly-once and at-least-once fixes
are correctly implemented at the unit test level**:

- Deduplication fires on every `commit()` call (not just the first).
- `DeltaSinkInternal` structurally implements the interface Flink requires to preserve state.
- `appId` is stored and retrieved correctly by `DeltaWriterBucketState`.
- Partial deduplication correctly commits new files while filtering already-committed ones.
- Concurrent writer paths are correctly ignored during deduplication — at-least-once is upheld.

---

## What the Test Suite Does NOT Prove

None of these are end-to-end integration tests. They do **not** prove:

1. That Flink actually calls `snapshotState()` / `restoreWriter()` in a real cluster recovery
   scenario.
2. That the `DeltaWriterBucketStateSerializer` correctly round-trips the `appId` through Flink's
   checkpoint storage (binary serialization path).
3. That no other code path in the pipeline silently generates a fresh `appId` on recovery.
4. That the fix holds under concurrent writers, rescaling, or partial checkpoint failures.

Test 3 indirectly highlights this gap: if the `SupportsWriterState` plumbing silently failed
(e.g., a serializer bug producing a wrong UUID), the system would fall back exactly to the
violation scenario that Test 3 demonstrates — and none of the other 5 tests would catch it.

---

## What Is Needed for a Full Guarantee

A true end-to-end exactly-once guarantee would require an **integration test** that:

1. Starts a real Flink job writing to a Delta table.
2. Triggers a checkpoint and confirms it completes.
3. Kills the job mid-stream (before or after a second checkpoint).
4. Restores the job from the checkpoint.
5. Inspects the Delta Log for duplicate `AddFile` entries across versions.
6. Asserts that no file path appears in more than one Delta Log version.

Without this, the guarantee is unit-level only: the deduplication logic is correct given a
correctly restored `appId`, but the end-to-end path that delivers that `appId` is not tested.
