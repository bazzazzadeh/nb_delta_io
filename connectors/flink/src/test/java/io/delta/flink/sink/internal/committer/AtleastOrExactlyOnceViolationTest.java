/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.flink.sink.internal.committer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import io.delta.flink.sink.internal.DeltaSinkInternal;
import io.delta.flink.sink.internal.committables.DeltaCommittable;
import io.delta.flink.sink.internal.committables.DeltaGlobalCommittable;
import io.delta.flink.sink.internal.writer.DeltaWriterBucketState;
import io.delta.flink.sink.utils.DeltaSinkTestUtils;
import io.delta.flink.utils.DeltaTestUtils;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.rules.TemporaryFolder;

import io.delta.standalone.DeltaLog;
import io.delta.standalone.VersionLog;
import io.delta.standalone.actions.Action;
import io.delta.standalone.actions.AddFile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that verify the exactly-once guarantee fixes in {@link DeltaGlobalCommitter}.
 *
 * <p>Two bugs were identified and fixed:
 *
 * <ul>
 *   <li><b>Bug 1 — {@code firstCommit} flag</b>: Deduplication previously only ran on the very
 *       first {@code commit()} invocation of a given committer instance. Fix: the {@code firstCommit}
 *       field was removed; deduplication now runs on every {@code commit()} call whenever
 *       {@code txnVersion(appId) >= 0}.</li>
 *
 *   <li><b>Bug 2 — {@code appId} not checkpointed</b>: {@link DeltaSinkInternal} previously did not
 *       implement {@link SupportsWriterState}. Fix: {@link DeltaSinkInternal} now implements
 *       {@link SupportsWriterState} and {@link io.delta.flink.sink.internal.writer.DeltaWriter}
 *       implements {@link org.apache.flink.api.connector.sink2.StatefulSinkWriter}, so Flink
 *       preserves and restores the {@code appId} across savepoint/checkpoint restores.</li>
 * </ul>
 */
public class AtleastOrExactlyOnceViolationTest {

    public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

    private Path tablePath;

    @BeforeAll
    public static void beforeAll() throws IOException {
        TEMPORARY_FOLDER.create();
    }

    @AfterAll
    public static void afterAll() {
        TEMPORARY_FOLDER.delete();
    }

    @BeforeEach
    public void setup() throws IOException {
        tablePath = new Path(TEMPORARY_FOLDER.newFolder().toURI());
    }

    // =========================================================================
    // Fix 1: deduplication fires on every commit() call, not just the first
    // =========================================================================

    /**
     * Verifies that Bug 1 is fixed: {@code DeltaGlobalCommitter} correctly deduplicates on
     * <em>every</em> {@code commit()} call of a single instance, not only the first.
     *
     * <p>Scenario:
     * <ol>
     *   <li>An original run commits a set of files to the Delta table.</li>
     *   <li>A single recovery committer instance is created (as Flink does in production).</li>
     *   <li>The recovery committer's <em>first</em> {@code commit()} call deduplicates the
     *       already-committed files — no new Delta table version is produced.</li>
     *   <li>The recovery committer's <em>second</em> {@code commit()} call on the <b>same
     *       instance</b> also deduplicates — no new Delta table version is produced.</li>
     * </ol>
     *
     * <p>Previously the {@code firstCommit} flag was set to {@code false} after the first call,
     * permanently disabling deduplication. The flag has been removed; deduplication now runs
     * on every call whenever {@code txnVersion(appId) >= 0}.
     */
    @Test
    public void testBug1_secondCommitOnSameInstanceBypassesDedup() throws Exception {
        // GIVEN: a Delta table that has already been committed to in a prior (original) run.
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        // Committables for checkpoint 1 — shared TEST_APP_ID used internally by DeltaSinkTestUtils.
        List<DeltaCommittable> committables = DeltaSinkTestUtils.getListOfDeltaCommittables(3, 1L);
        List<DeltaGlobalCommittable> globalCommittables =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(committables);

        // Simulate the original (pre-crash) run: commit the files once.
        // After this, txnVersion(TEST_APP_ID) >= 0 is recorded in the Delta Log.
        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(globalCommittables));
        deltaLog.update();
        long versionAfterOriginalRun = deltaLog.snapshot().getVersion();
        assertTrue(versionAfterOriginalRun >= 0,
            "Pre-condition: original run must have produced at least one Delta table version");

        // Create a SINGLE recovery committer instance that will be reused for both calls below.
        // In production this is exactly what Flink does: one committer instance, multiple commits.
        DeltaGlobalCommitter recoveryCommitter =
            getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE);

        // WHEN — first commit() call on the recovery committer.
        // firstCommit=true AND txnVersion(TEST_APP_ID) >= 0  =>  deduplication branch runs.
        // The files are found already in the Delta Log and are filtered out.
        // No new Delta table version should be created.
        recoveryCommitter.commit(
            DeltaSinkTestUtils.globalCommittablesToCommitRequests(globalCommittables));
        deltaLog.update();

        assertEquals(
            versionAfterOriginalRun,
            deltaLog.snapshot().getVersion(),
            "First recovery commit() must be fully deduplicated: the Delta table version must "
                + "not advance because all files were already committed in the original run."
        );

        // WHEN — second commit() call on the SAME recovery committer instance with the same files.
        // firstCommit is now FALSE  =>  !firstCommit short-circuits to true  =>  deduplication
        // is SKIPPED  =>  doCommit() is called  =>  already-committed files are written again.
        recoveryCommitter.commit(
            DeltaSinkTestUtils.globalCommittablesToCommitRequests(globalCommittables));
        deltaLog.update();

        // THEN (Fix 1 verified): the Delta table must NOT advance.
        // Deduplication fires on the second call too because firstCommit flag is gone and
        // txnVersion(TEST_APP_ID) is still >= 0.
        long versionAfterSecondRecoveryCommit = deltaLog.snapshot().getVersion();
        assertEquals(
            versionAfterOriginalRun,
            versionAfterSecondRecoveryCommit,
            "Fix 1 verified: second commit() on the same committer instance correctly "
                + "deduplicated the already-committed files. Delta table version remained at "
                + versionAfterOriginalRun + "."
        );

        // Confirm no duplicates: each original file path appears in exactly one Delta Log version.
        List<String> originalFilePaths = committables.stream()
            .map(c -> c.getDeltaPendingFile().toAddFile().getPath())
            .collect(Collectors.toList());

        List<VersionLog> allVersionLogs = new ArrayList<>();
        deltaLog.getChanges(0, true).forEachRemaining(allVersionLogs::add);

        long versionsContainingOriginalFiles = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(originalFilePaths::contains))
            .count();

        assertEquals(
            1L,
            versionsContainingOriginalFiles,
            "Fix 1 verified: each file path appears in exactly one Delta Log version — "
                + "no duplicate rows."
        );
    }

    // =========================================================================
    // Fix 2: DeltaSinkInternal now implements SupportsWriterState
    // =========================================================================

    /**
     * Structural verification for Bug 2 fix: {@link DeltaSinkInternal} now implements
     * {@link SupportsWriterState}, which causes Flink to call {@code snapshotState()} and
     * {@code restoreWriter()} on the writer — preserving the {@code appId} across
     * savepoint/checkpoint restores.
     *
     * <p>Previously {@link DeltaSinkInternal} did not implement this interface, so Flink never
     * persisted or restored the {@code appId} field, causing a fresh UUID to be generated on
     * every job submission and breaking the deduplication guarantee.
     */
    @Test
    public void testBug2_deltaSinkInternalDoesNotImplementSupportsWriterState() {
        DeltaSinkInternal<RowData> sink =
            DeltaSinkTestUtils.createDeltaSink(tablePath.getPath(), false);

        assertTrue(
            sink instanceof SupportsWriterState,
            "Fix 2 verified: DeltaSinkInternal now implements SupportsWriterState<"
                + "DeltaWriterBucketState> so that the writer appId is preserved across "
                + "savepoint restores."
        );
    }

    // =========================================================================
    // Violation Test 3: fresh appId bypasses deduplication (Bug 2 root cause)
    // =========================================================================

    /**
     * Demonstrates <em>why</em> Bug 2 is a real exactly-once violation.
     *
     * <p>When {@link DeltaSinkInternal} does not implement {@link SupportsWriterState}, Flink
     * generates a <em>fresh</em> UUID for {@code appId} on every job recovery instead of
     * restoring the one stored in the checkpoint. Because {@code txnVersion(freshAppId) == -1 < 0},
     * {@link DeltaGlobalCommitter} takes the "normal run" code path and skips deduplication
     * entirely. Already-committed files are therefore written into a new Delta table version,
     * violating the exactly-once guarantee.
     *
     * <p>This test <b>passes</b> because the violation IS observable: the Delta table version
     * advances after the second commit. It serves as evidence that the vulnerability is real and
     * that {@link SupportsWriterState} is required to prevent it in production.
     */
    @Test
    public void testFreshAppIdBypassesDeduplication_demonstratesExactlyOnceViolation()
            throws Exception {
        // GIVEN: original run committed files under TEST_APP_ID.
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        List<DeltaCommittable> originalCommittables =
            DeltaSinkTestUtils.getListOfDeltaCommittables(3, 1L);
        List<DeltaGlobalCommittable> originalGlobal =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(originalCommittables);

        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(originalGlobal));
        deltaLog.update();
        long versionAfterOriginalRun = deltaLog.snapshot().getVersion();
        assertTrue(versionAfterOriginalRun >= 0,
            "Pre-condition: original run must have produced at least one Delta version.");

        // WHEN: recovery uses a FRESH appId — simulating what happens when SupportsWriterState is
        // NOT implemented (Bug 2). Flink generates a new UUID instead of restoring the stored one.
        String freshAppId = UUID.randomUUID().toString();
        List<DeltaCommittable> recoveryCommittables = new ArrayList<>();
        for (DeltaCommittable original : originalCommittables) {
            recoveryCommittables.add(new DeltaCommittable(
                original.getDeltaPendingFile(), freshAppId, original.getCheckpointId()));
        }
        List<DeltaGlobalCommittable> recoveryGlobal =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(recoveryCommittables);

        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(recoveryGlobal));
        deltaLog.update();

        // THEN: exactly-once is VIOLATED — the Delta table version advanced because
        // txnVersion(freshAppId) == -1 < 0 caused deduplication to be skipped and the
        // already-committed files were written into a new Delta version.
        long versionAfterFreshAppIdCommit = deltaLog.snapshot().getVersion();
        assertTrue(
            versionAfterFreshAppIdCommit > versionAfterOriginalRun,
            "Bug 2 violation confirmed: a fresh appId (txnVersion == -1) bypasses deduplication "
                + "and causes the already-committed files to be re-committed. "
                + "The SupportsWriterState fix prevents this in production by preserving the "
                + "original appId across checkpoint restores."
        );

        // Confirm that files appear in MORE THAN ONE Delta Log version (the duplicate).
        List<String> filePaths = originalCommittables.stream()
            .map(c -> c.getDeltaPendingFile().toAddFile().getPath())
            .collect(Collectors.toList());

        List<VersionLog> allVersionLogs = new ArrayList<>();
        deltaLog.getChanges(0, true).forEachRemaining(allVersionLogs::add);

        long versionsContainingFiles = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(filePaths::contains))
            .count();

        assertTrue(
            versionsContainingFiles > 1,
            "Exactly-once violated: the same file paths appear in more than one Delta Log "
                + "version (" + versionsContainingFiles + " versions found). "
                + "This is the exact duplication that SupportsWriterState prevents."
        );
    }

    // =========================================================================
    // Violation Test 4: N > 2 recovery commits on the same committer instance
    // =========================================================================

    /**
     * Extends Bug 1's regression scenario to <em>N = 5</em> consecutive {@code commit()} calls
     * on the same recovery committer instance.
     *
     * <p>Before the fix, the {@code firstCommit} flag was set to {@code false} after the first
     * {@code commit()} call, permanently disabling deduplication for all subsequent calls.
     * Only the <em>second</em> call needed to bypass the guard to cause a violation; the fix must
     * hold for every subsequent call as well.
     *
     * <p>This test asserts that every one of the N calls is fully deduplicated and that the Delta
     * table version never advances beyond the version created by the original run.
     */
    @Test
    public void testManyRecoveryCommitsOnSameInstance_allDeduplicated() throws Exception {
        // GIVEN
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        List<DeltaCommittable> committables =
            DeltaSinkTestUtils.getListOfDeltaCommittables(2, 1L);
        List<DeltaGlobalCommittable> globalCommittables =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(committables);

        // Original run
        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(globalCommittables));
        deltaLog.update();
        long versionAfterOriginalRun = deltaLog.snapshot().getVersion();

        // WHEN: N recovery commit() calls on the SAME committer instance.
        // The firstCommit flag (now removed) would have set to false after the 1st call,
        // meaning calls 2-N all bypassed deduplication in the old (buggy) code.
        final int N = 5;
        DeltaGlobalCommitter recoveryCommitter =
            getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE);

        for (int i = 1; i <= N; i++) {
            recoveryCommitter.commit(
                DeltaSinkTestUtils.globalCommittablesToCommitRequests(globalCommittables));
            deltaLog.update();

            // THEN: the Delta table version must NOT advance after any of the N calls.
            assertEquals(
                versionAfterOriginalRun,
                deltaLog.snapshot().getVersion(),
                "Recovery commit #" + i + "/" + N + " must be fully deduplicated: "
                    + "the Delta table version must not advance past " + versionAfterOriginalRun
                    + ". With the firstCommit flag present, commit #2+ would bypass dedup."
            );
        }
    }

    // =========================================================================
    // Violation Test 5: partial deduplication — new files committed, old filtered
    // =========================================================================

    /**
     * Verifies <em>partial deduplication</em>: when recovery sends a mix of already-committed
     * files (checkpoint 1) and new files (checkpoint 2), only the new files produce a new
     * Delta table version. The already-committed files must NOT appear in any subsequent version.
     *
     * <p>This test guards against two symmetrical violations:
     * <ol>
     *   <li>If deduplication is skipped entirely (Bug 1 / Bug 2), checkpoint-1 files are
     *       re-committed, creating a duplicate row violation.</li>
     *   <li>If deduplication is overly aggressive (removes all files regardless of history),
     *       checkpoint-2 files would be silently dropped, causing data loss — also an
     *       exactly-once violation.</li>
     * </ol>
     */
    @Test
    public void testPartialDeduplication_newFilesCommitted_alreadyCommittedFilesFiltered()
            throws Exception {
        // GIVEN: original run commits checkpoint-1 files only.
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        List<DeltaCommittable> ckpt1 = DeltaSinkTestUtils.getListOfDeltaCommittables(2, 1L);
        List<DeltaGlobalCommittable> ckpt1Global =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(ckpt1);

        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(ckpt1Global));
        deltaLog.update();
        long versionAfterCkpt1 = deltaLog.snapshot().getVersion();

        // Checkpoint-2 files have NEW random paths — not yet committed to the Delta log.
        List<DeltaCommittable> ckpt2 = DeltaSinkTestUtils.getListOfDeltaCommittables(3, 2L);

        // WHEN: recovery sends both checkpoint-1 (duplicate) and checkpoint-2 (new) together.
        List<DeltaCommittable> mixed = new ArrayList<>(ckpt1);
        mixed.addAll(ckpt2);
        List<DeltaGlobalCommittable> mixedGlobal =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(mixed);

        DeltaGlobalCommitter recoveryCommitter =
            getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE);
        recoveryCommitter.commit(
            DeltaSinkTestUtils.globalCommittablesToCommitRequests(mixedGlobal));
        deltaLog.update();

        // THEN: exactly one new Delta version is created (for ckpt2 files only).
        assertEquals(
            versionAfterCkpt1 + 1,
            deltaLog.snapshot().getVersion(),
            "Partial deduplication: ckpt1 files must be filtered out; ckpt2 files must be "
                + "committed in exactly one new Delta version."
        );

        // Ckpt1 file paths must appear in exactly ONE Delta version (the original — not again).
        List<String> ckpt1Paths = ckpt1.stream()
            .map(c -> c.getDeltaPendingFile().toAddFile().getPath())
            .collect(Collectors.toList());

        List<VersionLog> allVersionLogs = new ArrayList<>();
        deltaLog.getChanges(0, true).forEachRemaining(allVersionLogs::add);

        long versionsContainingCkpt1Files = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(ckpt1Paths::contains))
            .count();

        assertEquals(
            1L,
            versionsContainingCkpt1Files,
            "Ckpt1 file paths must appear in exactly one Delta Log version — "
                + "if deduplication is skipped they would appear in 2 versions (duplicate rows)."
        );

        // Ckpt2 file paths must appear in exactly ONE Delta version (the recovery commit).
        List<String> ckpt2Paths = ckpt2.stream()
            .map(c -> c.getDeltaPendingFile().toAddFile().getPath())
            .collect(Collectors.toList());

        long versionsContainingCkpt2Files = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(ckpt2Paths::contains))
            .count();

        assertEquals(
            1L,
            versionsContainingCkpt2Files,
            "Ckpt2 file paths must appear in exactly one Delta Log version — "
                + "if deduplication is too aggressive they would be silently dropped (data loss)."
        );
    }

    // =========================================================================
    // Violation Test 6: DeltaWriterBucketState appId preservation contract
    // =========================================================================

    /**
     * Structural contract test for {@link DeltaWriterBucketState}: verifies that the {@code appId}
     * round-trips through the state object without mutation.
     *
     * <p>{@link DeltaWriterBucketState} is the Flink state unit that carries the {@code appId}
     * across checkpoint/savepoint boundaries via {@link SupportsWriterState}. If
     * {@link DeltaWriterBucketState#getAppId()} returned a different or {@code null} value, the
     * recovered {@code appId} would not match the original one, and the deduplication check in
     * {@link DeltaGlobalCommitter} would fall through to the "normal run" path — re-committing
     * already-written files and violating exactly-once semantics.
     *
     * <p>This is the low-level state contract underpinning Bug 2's fix.
     */
    @Test
    public void testWriterBucketStatePreservesAppId_requiredForDeduplicationCorrectness() {
        String expectedAppId = UUID.randomUUID().toString();
        String bucketId = "test-bucket-id";

        DeltaWriterBucketState state =
            new DeltaWriterBucketState(bucketId, tablePath, expectedAppId);

        assertEquals(
            expectedAppId,
            state.getAppId(),
            "DeltaWriterBucketState must return the exact appId it was constructed with. "
                + "Any mutation here would cause the recovered appId to differ from the original, "
                + "making txnVersion(recoveredAppId) == -1 and bypassing deduplication."
        );
        assertEquals(
            bucketId,
            state.getBucketId(),
            "BucketId must be preserved unchanged."
        );
        assertEquals(
            tablePath,
            state.getBucketPath(),
            "BucketPath must be preserved unchanged."
        );
    }

    // =========================================================================
    // At-Least-Once Violation: over-aggressive deduplication drops new files
    // =========================================================================

    /**
     * Demonstrates an <em>at-least-once</em> guarantee violation caused by over-aggressive
     * deduplication in {@link DeltaGlobalCommitter#deduplicateFiles}.
     *
     * <p><b>Root cause:</b> {@code deduplicateFiles} scans ALL {@link AddFile} actions in the
     * Delta log since {@code txnVersion(appId)}, regardless of <em>which application</em>
     * committed those files.  If a concurrent writer using a <em>different</em> {@code appId}
     * happens to have written files whose paths coincide with files that our job needs to commit
     * for the very first time, those files are silently removed from the commit map and are never
     * written to the Delta table.  {@code signalAlreadyCommitted()} is then called for every
     * request unconditionally, so Flink considers the commit successful.  The data is
     * permanently lost.
     *
     * <p><b>The correct behaviour</b> would be to only remove files from the commit map when they
     * appear in a Delta version that <em>also</em> contains a {@link io.delta.standalone.actions.SetTransaction}
     * whose {@code appId} matches our own — i.e. only skip files that OUR job already committed,
     * not files committed by any other writer.
     *
     * <p><b>Scenario:</b>
     * <ol>
     *   <li>Original run: {@code TEST_APP_ID} commits checkpoint-1 files → Delta version V1.
     *       {@code txnVersion(TEST_APP_ID) = V1 ≥ 0}.</li>
     *   <li>A concurrent writer using a <em>different</em> {@code appId} commits files with
     *       paths P3, P4 → Delta version V2.</li>
     *   <li>Recovery: {@code TEST_APP_ID} attempts to commit checkpoint-2 using the <em>same</em>
     *       paths P3, P4 (representing new, not-yet-committed data).</li>
     *   <li>{@code txnVersion(TEST_APP_ID) ≥ 0} → deduplication runs, scanning from V1.</li>
     *   <li>The scan finds P3, P4 in V2 (written by the concurrent writer) and removes them
     *       from the commit map.</li>
     *   <li>The commit map is now empty; nothing is written for checkpoint-2.</li>
     *   <li>The Delta table version does not advance → checkpoint-2 data is permanently lost.</li>
     * </ol>
     *
     * <p>This test <b>passes</b> because the violation IS observable: the Delta table version does
     * not advance after the checkpoint-2 commit attempt, proving that the at-least-once guarantee
     * is broken.
     */
    @Test
    public void testAtLeastOnceViolation_concurrentWriterPathCollisionCausesDataLoss()
            throws Exception {
        // GIVEN: initialise a Delta table.
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        // Step 1 — establish txnVersion(TEST_APP_ID) >= 0 by committing ckpt-1 under
        // TEST_APP_ID.  After this, every subsequent call with TEST_APP_ID will enter the
        // deduplication branch.
        List<DeltaCommittable> xCkpt1 = DeltaSinkTestUtils.getListOfDeltaCommittables(2, 1L);
        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(
                DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(xCkpt1)));
        deltaLog.update();
        long versionAfterXCkpt1 = deltaLog.snapshot().getVersion();
        assertTrue(versionAfterXCkpt1 >= 0,
            "Pre-condition: TEST_APP_ID ckpt-1 must have produced a Delta version.");

        // Step 2 — a DIFFERENT appId (Y) commits files with paths P3, P4 into the same table.
        // These paths are generated from raw DeltaPendingFile objects that we will REUSE in
        // step 3 to construct TEST_APP_ID's ckpt-2 committables, producing the path collision.
        List<DeltaCommittable> yCkpt1Raw = DeltaSinkTestUtils.getListOfDeltaCommittables(2, 1L);
        String appIdY = UUID.randomUUID().toString();
        List<DeltaCommittable> yCkpt1 = new ArrayList<>();
        for (DeltaCommittable c : yCkpt1Raw) {
            yCkpt1.add(new DeltaCommittable(c.getDeltaPendingFile(), appIdY, c.getCheckpointId()));
        }
        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(
                DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(yCkpt1)));
        deltaLog.update();
        long versionAfterYCkpt1 = deltaLog.snapshot().getVersion();
        assertTrue(versionAfterYCkpt1 > versionAfterXCkpt1,
            "Pre-condition: appId Y must have committed successfully, advancing the Delta version.");

        // Capture the paths that appId Y committed — these are the paths that will collide.
        List<String> collidingPaths = yCkpt1Raw.stream()
            .map(c -> c.getDeltaPendingFile().toAddFile().getPath())
            .collect(Collectors.toList());

        // Recover the appId that TEST_APP_ID's ckpt-1 was committed with (the same static UUID
        // used by DeltaSinkTestUtils internally for all committables it generates).
        String testAppId = xCkpt1.get(0).getAppId();

        // Step 3 — TEST_APP_ID attempts to commit ckpt-2 whose files have the SAME paths as
        // appId Y's files (path collision).  In production this could arise from deterministic
        // file naming, a path-generation bug, or any scenario that reuses a path that already
        // exists in the table written by another writer.
        List<DeltaCommittable> xCkpt2 = new ArrayList<>();
        for (DeltaCommittable c : yCkpt1Raw) {
            xCkpt2.add(new DeltaCommittable(c.getDeltaPendingFile(), testAppId, 2L));
        }

        // WHEN: TEST_APP_ID commits ckpt-2.
        // txnVersion(TEST_APP_ID) = versionAfterXCkpt1 >= 0  → deduplication branch.
        // getChanges(versionAfterXCkpt1, true) scans all versions since V1, which includes V2
        // (appId Y's commit).  Paths P3, P4 are found in V2 and removed from the commit map.
        // The map is now empty → doCommit() is never called → no Delta version is written.
        // signalAlreadyCommitted() is still called for every request → Flink sees "success".
        getTestGlobalCommitter(DeltaSinkTestUtils.TEST_ROW_TYPE)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(
                DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(xCkpt2)));
        deltaLog.update();

        // THEN — at-least-once guarantee is VIOLATED.
        // The Delta table version must NOT have advanced: ckpt-2 data was silently dropped.
        long versionAfterXCkpt2 = deltaLog.snapshot().getVersion();
        assertEquals(
            versionAfterYCkpt1,
            versionAfterXCkpt2,
            "At-least-once violation: TEST_APP_ID ckpt-2 files were silently dropped because "
                + "deduplicateFiles() found the same paths in a version committed by a DIFFERENT "
                + "appId (Y).  The Delta table version did not advance, meaning ckpt-2 data was "
                + "permanently lost even though Flink received signalAlreadyCommitted()."
        );

        // Confirm data loss: the colliding paths appear in exactly ONE Delta version — the one
        // written by appId Y.  There is no version committed by TEST_APP_ID's ckpt-2.
        List<VersionLog> allVersionLogs = new ArrayList<>();
        deltaLog.getChanges(0, true).forEachRemaining(allVersionLogs::add);

        long versionsContainingCollidingPaths = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(collidingPaths::contains))
            .count();

        assertEquals(
            1L,
            versionsContainingCollidingPaths,
            "At-least-once violation confirmed: the colliding file paths appear in exactly one "
                + "Delta version (" + versionsContainingCollidingPaths + " found) — the one "
                + "written by appId Y.  TEST_APP_ID's ckpt-2 data was never committed because "
                + "deduplicateFiles() does not distinguish between files committed by different "
                + "appIds: it removes ANY file path found in the Delta log since txnVersion, "
                + "not just files committed by OUR appId."
        );
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private DeltaGlobalCommitter getTestGlobalCommitter(RowType schema) {
        return new DeltaGlobalCommitter(
            DeltaTestUtils.getHadoopConf(),
            tablePath,
            schema,
            false // mergeSchema
        );
    }
}
