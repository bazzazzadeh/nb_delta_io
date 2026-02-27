# At-Least-Once Violation Scenario in Delta Flink Sink

## Overview

The Delta Flink sink contains a bug in `DeltaGlobalCommitter.deduplicateFiles()` that can cause
**permanent, silent data loss** even though the at-least-once guarantee is supposed to be the
weaker — and therefore easier to satisfy — of the two delivery guarantees.  The bug is triggered
when a concurrent writer using a **different `appId`** happens to commit files whose paths
coincide with the files that our Flink job needs to write.

---

## Background: How Deduplication Is Supposed to Work

When `DeltaGlobalCommitter.commit()` is called after a Flink job recovery, the committer needs to
decide which files in the recovered checkpoint have already been written to the Delta table and
which have not.  The logic lives in `getCommittablesPerCheckpoint()`:

1. Call `deltaLog.startTransaction().txnVersion(appId)`.
   - If the result is `< 0`, this `appId` has never committed anything → normal run, no
     deduplication needed.
   - If the result is `>= 0` (call it `V_txn`), this `appId` committed something at or before
     Delta version `V_txn` → recovery mode, deduplication required.

2. In recovery mode, `deduplicateFiles()` is called.  It:
   a. Builds a map `{ relative_path → CheckpointData }` for every file in the recovered
      committables.
   b. Calls `deltaLog.getChanges(V_txn, true)` to iterate over **all** Delta versions from
      `V_txn` onwards.
   c. For each `AddFile` action found in those versions, removes the corresponding entry from
      the map.
   d. Returns the entries that remain in the map as the files still to be committed.

3. The files returned by `deduplicateFiles()` are then committed via `doCommit()`.

4. **Unconditionally**, after the commit loop, every `CommitRequest` is marked done via
   `request.signalAlreadyCommitted()` — Flink is told "success" regardless of whether any files
   were actually written.

The intent is correct: skip files that our job already committed.  The implementation is wrong:
it skips files based purely on path, **without checking which `appId` committed them**.

---

## The Buggy Code

`DeltaGlobalCommitter.java`, `deduplicateFiles()` (lines ~334–355):

```java
// failOnDataLoss=true — scans ALL versions >= tableVersion
Iterator<VersionLog> changes = deltaLog.getChanges(tableVersion, true);

while (changes.hasNext()) {
    VersionLog versionLog = changes.next();
    try (CloseableIterator<Action> actionsIterator = versionLog.getActionsIterator()) {
        actionsIterator.forEachRemaining(action -> {
            if (action instanceof AddFile) {
                // BUG: removes the path from our commit map regardless of WHICH appId
                // wrote this AddFile.  There is no check for a SetTransaction whose
                // appId matches our own appId.
                CheckpointData remove =
                    filePathToActionMap.remove(((AddFile) action).getPath());
                if (remove != null) {
                    duplicatedFiles.add(remove.addFile.getPath());
                }
            }
        });
    }
}
```

The scan looks at every `AddFile` in the log since `V_txn`.  If any of those `AddFile` entries
has a path that matches a file in our commit map, the file is removed from the map and will
**never be written**.  It does not matter who wrote it.

---

## Step-by-Step Violation Scenario

### Actors

| Actor | `appId` | Role |
|-------|---------|------|
| Flink job X | `TEST_APP_ID` (a stable UUID persisted in Flink state) | Our job |
| Concurrent writer Y | `appId-Y` (a different UUID) | Any other writer to the same table |

### Timeline

```
Time  Event
────  ─────────────────────────────────────────────────────────────────────────────
T1    Flink job X runs normally.
      X commits checkpoint-1: files F1, F2.
      Delta log: version V1 contains AddFile(F1), AddFile(F2), SetTransaction(TEST_APP_ID, V1).
      txnVersion(TEST_APP_ID) = V1 >= 0.

T2    The Flink job crashes (e.g. TaskManager failure) immediately after checkpoint-2
      is taken by Flink but BEFORE the global committer has a chance to call commit()
      for checkpoint-2.  Checkpoint-2 contains files F3, F4 (new data, never written).

T3    Concurrent writer Y (running independently, e.g. a Spark job or another Flink
      job writing to the same table) commits its own batch of files.
      Y's files happen to have the SAME relative paths as F3 and F4.
      Delta log: version V2 contains AddFile(F3), AddFile(F4), SetTransaction(appId-Y, V2).

      Note: path collisions are realistic when:
        - file names are deterministic (e.g. derived from partition key + sequence number),
        - two jobs share a staging directory,
        - or a path-generation bug produces collisions.

T4    The Flink job X is restarted and restores from checkpoint-2.
      The global committer receives the recovered committables: files F3, F4 under
      TEST_APP_ID, checkpoint-id = 2.

T5    DeltaGlobalCommitter.commit() is called.
      Inside getCommittablesPerCheckpoint():
        txnVersion(TEST_APP_ID) = V1 >= 0  →  deduplication branch.

T6    deduplicateFiles() runs:
      1. Builds map: { "F3" → CheckpointData(F3), "F4" → CheckpointData(F4) }.
      2. Calls deltaLog.getChanges(V1, true).
         This returns version log V1 and version log V2.
      3. Iterates V1: AddFile(F1), AddFile(F2) — neither F1 nor F2 is in the map → no removal.
      4. Iterates V2: AddFile(F3) → map.remove("F3") ✓ (removed).
                      AddFile(F4) → map.remove("F4") ✓ (removed).
         The SetTransaction(appId-Y, V2) action is present in V2, but the code never
         checks it.  It does not verify that appId-Y == TEST_APP_ID before removing.
      5. Map is now EMPTY.  Returns empty collection.

T7    Back in commit():
      committablesPerCheckpoint is empty → the for-each loop over doCommit() executes
      zero times → no transaction is committed → Delta log remains at version V2.

T8    Still in commit(), unconditionally:
      for (CommitRequest<DeltaCommittable> request : commitRequests) {
          request.signalAlreadyCommitted();   // ← called for EVERY request
      }
      Flink receives "success" for checkpoint-2.
      Flink advances its checkpoint cursor.  Checkpoint-2 is considered complete.

T9    Files F3 and F4 — the data from Flink job X's checkpoint-2 — are NEVER written
      to the Delta table under TEST_APP_ID.  They exist in the Delta log only in the
      version written by appId-Y.  From the perspective of Flink job X, this data is
      permanently lost.
```

### State of the Delta Log After T9

| Delta Version | Actions | Writer |
|---|---|---|
| V1 | `AddFile(F1)`, `AddFile(F2)`, `SetTransaction(TEST_APP_ID, V1)` | Flink job X, ckpt-1 |
| V2 | `AddFile(F3)`, `AddFile(F4)`, `SetTransaction(appId-Y, V2)` | Concurrent writer Y |

Version V3 (which should contain Flink job X's checkpoint-2 data) **does not exist**.

---

## Why This Violates At-Least-Once

The at-least-once guarantee requires that every record that was acknowledged by Flink's checkpoint
mechanism is eventually written to the sink at least once.  Here:

- Flink took checkpoint-2, which means records R3 and R4 (written to files F3 and F4) were
  acknowledged.
- `signalAlreadyCommitted()` told Flink the commit succeeded.
- But files F3 and F4 written by **Flink job X** never appear in a Delta version attributed to
  `TEST_APP_ID`.
- The data in R3 and R4 is lost from the perspective of Flink job X's output stream.

Note: the files written by Y happen to share the same paths, but their content may be completely
different.  Even if the content were identical, the semantic guarantee is broken because Flink
job X's data pipeline produced those records and they were never durably committed by that job.

---

## Root Cause (One Sentence)

`deduplicateFiles()` removes a file from the commit map whenever its path appears in **any**
`AddFile` action anywhere in the Delta log since `V_txn`, without verifying that the `AddFile`
belongs to a Delta version that **also** contains a `SetTransaction` for **our own `appId`**.

---

## The Correct Fix

Before removing a file path from the commit map, check whether the version being scanned was
committed by our own `appId`.  Concretely, a version should only cause removals if it contains a
`SetTransaction` whose `appId` field equals the `appId` of the Flink job:

```java
while (changes.hasNext()) {
    VersionLog versionLog = changes.next();
    List<Action> actions = new ArrayList<>();
    try (CloseableIterator<Action> it = versionLog.getActionsIterator()) {
        it.forEachRemaining(actions::add);
    }

    // Only deduplicate against versions committed by OUR appId.
    boolean committedByUs = actions.stream()
        .filter(a -> a instanceof SetTransaction)
        .map(a -> ((SetTransaction) a).getAppId())
        .anyMatch(appId::equals);

    if (committedByUs) {
        for (Action action : actions) {
            if (action instanceof AddFile) {
                filePathToActionMap.remove(((AddFile) action).getPath());
            }
        }
    }
}
```

With this fix:
- At T6 above, V2 contains `SetTransaction(appId-Y, V2)`.  `appId-Y != TEST_APP_ID` → no
  removals from the commit map.
- The map still contains F3 and F4 after the scan.
- `doCommit()` writes them → Delta log advances to V3 under `TEST_APP_ID`.
- At-least-once is restored.

---

## Observable Symptoms (Without the Fix)

- The Delta table version does **not** advance after a recovery commit, even though the global
  committer returns successfully.
- The recovered files appear in exactly **one** Delta version — the one written by the concurrent
  writer — with no second version attributable to our `appId`.
- Flink's operator metrics show a successful checkpoint, but the downstream Delta table is
  missing rows.
- The loss is **silent**: no exception is thrown, no warning is logged about data loss.  The log
  only records `"Files ignored after deduplication for first commit [F3, F4]"` — which is
  misleading because it implies they were previously committed by our job.

---

## Test Coverage

`ExactlyOnceViolationTest.java` — test 7:

```
testAtLeastOnceViolation_concurrentWriterPathCollisionCausesDataLoss
```

This test reproduces the exact scenario above and **passes** (PASS = the violation IS
observable):

1. Commits checkpoint-1 under `TEST_APP_ID` → establishes `txnVersion >= 0`.
2. Commits files with paths P3, P4 under `appId-Y` → Delta V2.
3. Attempts to commit checkpoint-2 under `TEST_APP_ID` with the same paths P3, P4.
4. Asserts that the Delta table version did **not** advance (V2 == V_after_ckpt2).
5. Asserts that the colliding paths appear in exactly **one** Delta version (Y's commit, not
   ours).
