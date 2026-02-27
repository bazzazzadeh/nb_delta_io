# Exactly-Once Bugs in `kd_pr_5472`

## Goal

Reviewing the `kd_pr_5472` branch of the Delta-Flink connector (49 commits ahead of `master`) to:
1. Understand what the branch does (commit summary)
2. Understand how exactly-once write guarantees are implemented
3. **Write a test that demonstrates exactly-once is NOT fully guaranteed in this implementation**

---

## Two Concrete Bugs That Break Exactly-Once Guarantees

### Bug 1 — `firstCommit` flag: deduplication only fires on the first `commit()` call per committer instance *(PRIMARY BUG — most testable)*

In `DeltaGlobalCommitter.java` line 256:
```java
this.firstCommit = false;  // set at end of first commit() call
```

The deduplication logic in `getCommittablesPerCheckpoint()` only runs when `firstCommit=true`. After the first `commit()` call, `firstCommit` is set to `false`, and ALL subsequent calls on the same instance skip deduplication entirely.

In Flink 2.0, a single `DeltaGlobalCommitter` instance can receive **multiple `commit()` calls** during recovery (e.g., when `max-concurrent-checkpoints > 1` means two checkpoint intervals are both unconfirmed at crash time). The second call's files are NOT checked against the Delta Log, even if they were already committed before the crash → **duplicate rows**.

**The existing test `testCommittablesFromDifferentCheckpointIntervalOneOutdated` silently masks this bug** by creating a **new `DeltaGlobalCommitter` instance** for each call (resetting `firstCommit=true`), rather than reusing the same instance as production does.

---

### Bug 2 — Writer state (`appId`) is never actually checkpointed *(STRUCTURAL BUG)*

In `DeltaWriter.java` line 239:
```java
// @Override   // Removed: SinkWriter interface changed in Flink 2.0
public List<DeltaWriterBucketState> snapshotState() { ... }
```

`DeltaSinkInternal` implements `Sink<IN>` but NOT `StatefulSink<IN, DeltaWriterBucketState>`. Flink 2.0 never calls `snapshotState()` or `initializeState()`. The `appId` (the idempotency anchor for deduplication) is never saved to or restored from Flink checkpoint state. The system only works today because `DeltaSinkBuilder` is serialized in the job graph (consistent within one job submission). In a savepoint + new job submission scenario, a new `appId` UUID is generated, `txnVersion(newAppId) = -1`, deduplication is bypassed entirely, and files already in the Delta Log get re-committed.

---

## Test Plan for Bug 1

The test should:
1. Create a **single** `DeltaGlobalCommitter` instance (NOT a new one per call)
2. Pre-populate the Delta Log with checkpoint 1's files (simulating a prior committed run)
3. Call `commit()` on the instance with checkpoint 1 files → `firstCommit=true` → dedup runs → files correctly skipped (Delta Log unchanged)
4. Call `commit()` **on the same instance** with checkpoint 2 files that are **also already in the Delta Log** → `firstCommit=false` → NO dedup → files committed **again** → duplicate rows in Delta table
5. Assert Delta Log shows duplicate `AddFile` entries for the same file paths

### Why existing tests miss this

- `testCommitTwice()` — creates NEW committer instance per call, so `firstCommit` always resets → test passes, bug not exposed
- `testCommittablesFromDifferentCheckpointIntervalOneOutdated()` — same pattern, new instance per call → bug not exposed
- The key difference for the new test is **reusing the same committer instance**

---

## Key Code Locations

| File | Location | Notes |
|------|----------|-------|
| `DeltaGlobalCommitter.java` | line 256 | `firstCommit = false` — dedup disabled after first call |
| `DeltaGlobalCommitter.java` | `getCommittablesPerCheckpoint()` | dedup logic gated on `firstCommit` |
| `DeltaWriter.java` | line 239 | `snapshotState()` never called by Flink 2.0 |
| `DeltaSinkInternal.java` | class declaration | implements `Sink<IN>`, not `StatefulSink` |

---

## Test Infrastructure (for reference)

- `DeltaSinkTestUtils.getListOfDeltaCommittables(int size, long checkpointId)` — creates committables with random file names
- `DeltaSinkTestUtils.globalCommittablesToCommitRequests(List<DeltaGlobalCommittable>)` — wraps for Flink 2.0 API
- `DeltaSinkTestUtils.TEST_ROW_TYPE` — standard 3-field schema
- `DeltaTestUtils.getHadoopConf()` — Hadoop config for local FS
- `DeltaTestUtils.initTestForNonPartitionedTable(path)` — initializes Delta table
- `TemporaryFolder` — for temp Delta table paths

### Primary test reference
`connectors/flink/src/test/java/io/delta/flink/sink/internal/committer/DeltaGlobalCommitterTest.java`

---

## Accomplished

- [x] Listed all 49 commits with descriptions in `BRANCH_COMMIT_SUMMARY.md`
- [x] Reviewed the exactly-once implementation and wrote `exactly_once_review.md`
- [x] Read all key source files: `DeltaCommitter.java`, `DeltaGlobalCommitter.java`, `DeltaSinkInternal.java`, `DeltaWriter.java`, `DeltaWriterBucketState.java`
- [x] Read all key test files: `DeltaGlobalCommitterTest.java`, `DeltaSinkTestUtils.java`
- [ ] **TODO**: Write the actual test file demonstrating the Bug 1 exactly-once violation
