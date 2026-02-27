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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import io.delta.flink.sink.internal.DeltaSinkInternal;
import io.delta.flink.sink.internal.committables.DeltaCommittable;
import io.delta.flink.sink.internal.committables.DeltaGlobalCommittable;
import io.delta.flink.sink.utils.DeltaSinkTestUtils;
import io.delta.flink.utils.DeltaTestUtils;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.functions.sink.filesystem.DeltaPendingFile;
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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that expose exactly-once guarantee violations in {@link DeltaGlobalCommitter}.
 *
 * <p>Two bugs are demonstrated:
 *
 * <ul>
 *   <li><b>Bug 1 — {@code firstCommit} flag</b>: Deduplication only runs on the very first
 *       {@code commit()} invocation of a given committer instance. Once {@code firstCommit} is set
 *       to {@code false}, every subsequent call skips deduplication entirely. In Flink 2.0 a
 *       single {@link DeltaGlobalCommitter} instance can receive multiple {@code commit()} calls
 *       during recovery. The second call's files are never checked against the Delta Log, so files
 *       already committed before a crash get re-committed, producing duplicate rows in the table.
 *       <br>
 *       The existing test {@code testCommitTwice} in {@link DeltaGlobalCommitterTest} silently
 *       masks this bug by creating a <em>new</em> committer instance for each call, which resets
 *       {@code firstCommit=true} each time.</li>
 *
 *   <li><b>Bug 2 — {@code appId} not checkpointed</b>: {@link DeltaSinkInternal} implements
 *       {@link org.apache.flink.api.connector.sink2.Sink} but NOT
 *       {@link SupportsWriterState}. Flink 2.0 therefore never calls {@code snapshotState()} or
 *       {@code initializeState()} on the writer. The {@code appId} UUID — the idempotency anchor
 *       for deduplication — is generated fresh in {@code DeltaSinkBuilder.generateNewAppId()} on
 *       every job submission. When a job is restarted from a savepoint, the new {@code appId} has
 *       no prior committed transactions ({@code txnVersion(newAppId) = -1}), so the deduplication
 *       condition {@code !firstCommit || txnVersion < 0} short-circuits to {@code true} and the
 *       "normal run" path (no deduplication) is taken. Files already present in the Delta Log are
 *       re-committed on the very first {@code commit()} call, producing duplicate rows.</li>
 * </ul>
 */
public class ExactlyOnceViolationTest {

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
    // Bug 1: firstCommit flag permanently disabled after first commit() call
    // =========================================================================

    /**
     * Demonstrates Bug 1: the {@code firstCommit} flag is set to {@code false} at the end of the
     * first {@code commit()} call. All subsequent calls on the same committer instance take the
     * "normal run" branch in {@code getCommittablesPerCheckpoint()}, which bypasses
     * deduplication entirely.
     *
     * <p>Scenario:
     * <ol>
     *   <li>An original run commits a set of files to the Delta table.</li>
     *   <li>A single recovery committer instance is created.</li>
     *   <li>The recovery committer's <em>first</em> {@code commit()} call correctly deduplicates
     *       the already-committed files ({@code firstCommit=true}, {@code txnVersion >= 0}) and
     *       produces no new Delta table version.</li>
     *   <li>The recovery committer's <em>second</em> {@code commit()} call on the <b>same
     *       instance</b> ({@code firstCommit=false}) skips deduplication and re-commits the same
     *       files, advancing the Delta table version and inserting duplicate rows.</li>
     * </ol>
     *
     * <p>The root cause is {@code DeltaGlobalCommitter.java:283}:
     * <pre>
     *   if (!this.firstCommit || lastCommittedTableVersion.get() &lt; 0) {
     *       // normal run — no deduplication
     *   } else {
     *       // deduplication
     *   }
     * </pre>
     * Once {@code firstCommit=false}, the condition is always {@code true} and deduplication is
     * permanently disabled for that instance.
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

        // THEN (Bug 1 exposed): the Delta table advanced to a new version.
        // If deduplication had run, the version would still equal versionAfterOriginalRun.
        long versionAfterSecondRecoveryCommit = deltaLog.snapshot().getVersion();
        assertTrue(
            versionAfterSecondRecoveryCommit > versionAfterOriginalRun,
            "Bug 1: second commit() on the same committer instance bypassed deduplication. "
                + "Delta table advanced from version " + versionAfterOriginalRun + " to "
                + versionAfterSecondRecoveryCommit
                + " — the same files were committed a second time."
        );

        // Confirm the duplicate: the original file paths appear in more than one Delta Log version.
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

        assertTrue(
            versionsContainingOriginalFiles > 1,
            "Bug 1: the same file paths appear in " + versionsContainingOriginalFiles
                + " Delta Log versions — duplicate rows are present in the table."
        );
    }

    // =========================================================================
    // Bug 2: appId is never checkpointed — new job submission generates fresh appId
    // =========================================================================

    /**
     * Demonstrates the behavioral consequence of Bug 2: when a job is resubmitted from a
     * savepoint, a brand-new {@code appId} UUID is generated (because {@link DeltaSinkInternal}
     * does not implement {@link SupportsWriterState} and therefore Flink never restores the
     * writer state that held the original {@code appId}).
     *
     * <p>Because the new {@code appId} has never been used before, {@code txnVersion(newAppId)}
     * returns {@code -1}. In {@code getCommittablesPerCheckpoint()} the condition
     * {@code !firstCommit || txnVersion < 0} evaluates to {@code true} even on the very first
     * {@code commit()} call, directing execution to the "normal run" path (no deduplication).
     * The files already present in the Delta Log are re-committed, producing duplicate rows.
     *
     * <p>This test simulates the savepoint-restore scenario by:
     * <ol>
     *   <li>Committing a set of files under {@code appIdOriginal}.</li>
     *   <li>Creating identical committables (same file names) tagged with a fresh
     *       {@code appIdNew}, mimicking what Flink would produce after a savepoint restore.</li>
     *   <li>Calling {@code commit()} on a new committer with {@code appIdNew} — deduplication is
     *       bypassed on the very first call, and the files are committed a second time.</li>
     * </ol>
     */
    @Test
    public void testBug2_freshAppIdAfterSavepointRestoreBypassesDedup() throws Exception {
        // GIVEN: a Delta table committed under a known original appId.
        DeltaTestUtils.initTestForNonPartitionedTable(tablePath.getPath());
        DeltaLog deltaLog = DeltaLog.forTable(DeltaTestUtils.getHadoopConf(), tablePath.getPath());

        String appIdOriginal = UUID.randomUUID().toString();
        // Simulate the fresh appId that DeltaSinkBuilder generates on a new job submission.
        String appIdNewJobSubmission = UUID.randomUUID().toString();

        // Use deterministic file names so we can create identical committables under both appIds.
        List<String> fixedFileNames = List.of(
            "data-part-0-" + UUID.randomUUID() + ".snappy.parquet",
            "data-part-1-" + UUID.randomUUID() + ".snappy.parquet",
            "data-part-2-" + UUID.randomUUID() + ".snappy.parquet"
        );

        // Original run: commit the files under appIdOriginal.
        List<DeltaCommittable> originalCommittables =
            buildCommittablesForFileNames(fixedFileNames, 1L, appIdOriginal);
        List<DeltaGlobalCommittable> originalGlobalCommittables =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(originalCommittables);

        new DeltaGlobalCommitter(
            DeltaTestUtils.getHadoopConf(), tablePath, DeltaSinkTestUtils.TEST_ROW_TYPE, false)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(originalGlobalCommittables));
        deltaLog.update();
        long versionAfterOriginalRun = deltaLog.snapshot().getVersion();
        assertTrue(versionAfterOriginalRun >= 0,
            "Pre-condition: original run must have produced at least one Delta table version");

        // WHEN: the job is resubmitted from savepoint.
        // Because DeltaSinkInternal does not implement SupportsWriterState, the writer's appId
        // is NOT restored from state. DeltaSinkBuilder.generateNewAppId() produces appIdNew.
        // The replay writes the same data files, now tagged with appIdNewJobSubmission.
        List<DeltaCommittable> replayCommittables =
            buildCommittablesForFileNames(fixedFileNames, 1L, appIdNewJobSubmission);
        List<DeltaGlobalCommittable> replayGlobalCommittables =
            DeltaSinkTestUtils.getListOfDeltaGlobalCommittables(replayCommittables);

        // firstCommit=true, txnVersion(appIdNewJobSubmission)=-1  =>  condition is true
        // =>  "normal run" path  =>  NO deduplication  =>  same files committed again.
        new DeltaGlobalCommitter(
            DeltaTestUtils.getHadoopConf(), tablePath, DeltaSinkTestUtils.TEST_ROW_TYPE, false)
            .commit(DeltaSinkTestUtils.globalCommittablesToCommitRequests(replayGlobalCommittables));
        deltaLog.update();

        // THEN (Bug 2 exposed): the Delta table advanced on the very first commit() call of the
        // new committer. If appId had been preserved across the savepoint restore, txnVersion
        // would have been >= 0 and deduplication would have filtered out the duplicate files.
        long versionAfterReplay = deltaLog.snapshot().getVersion();
        assertTrue(
            versionAfterReplay > versionAfterOriginalRun,
            "Bug 2: a fresh appId after savepoint restore bypassed deduplication on the very "
                + "first commit() call. Delta table advanced from version "
                + versionAfterOriginalRun + " to " + versionAfterReplay
                + " — the same files were committed a second time."
        );

        // Confirm the duplicate: the fixed file names appear in more than one Delta Log version.
        List<VersionLog> allVersionLogs = new ArrayList<>();
        deltaLog.getChanges(0, true).forEachRemaining(allVersionLogs::add);

        long versionsContainingOriginalFiles = allVersionLogs.stream()
            .filter(vl -> vl.getActions().stream()
                .filter(a -> a instanceof AddFile)
                .map(a -> ((AddFile) a).getPath())
                .anyMatch(fixedFileNames::contains))
            .count();

        assertTrue(
            versionsContainingOriginalFiles > 1,
            "Bug 2: the same file paths appear in " + versionsContainingOriginalFiles
                + " Delta Log versions — duplicate rows are present in the table."
        );
    }

    /**
     * Structural assertion for Bug 2: {@link DeltaSinkInternal} does <b>not</b> implement
     * {@link SupportsWriterState}, which is the Flink 2.0 interface that would cause the
     * framework to call {@code snapshotState()} / {@code restoreState()} on the writer.
     *
     * <p>Without this interface, Flink never persists or restores the {@code appId} field inside
     * {@link io.delta.flink.sink.internal.writer.DeltaWriter}. Every job submission therefore
     * starts with a fresh UUID from {@code DeltaSinkBuilder.generateNewAppId()}, making the
     * idempotency mechanism ineffective after a savepoint restore.
     *
     * <p>The fix would be to implement {@code SupportsWriterState<DeltaWriterBucketState>} on
     * {@link DeltaSinkInternal} (analogous to how {@code FileSink} handles writer state in the
     * Flink connector files module).
     */
    @Test
    public void testBug2_deltaSinkInternalDoesNotImplementSupportsWriterState() {
        DeltaSinkInternal<RowData> sink =
            DeltaSinkTestUtils.createDeltaSink(tablePath.getPath(), false);

        assertFalse(
            sink instanceof SupportsWriterState,
            "Bug 2 (structural): DeltaSinkInternal must implement SupportsWriterState<"
                + "DeltaWriterBucketState> so that the writer appId is preserved across "
                + "savepoint restores. Without it, DeltaSinkBuilder.generateNewAppId() produces a "
                + "fresh UUID on every job submission, making txnVersion(newAppId)=-1 and "
                + "permanently disabling deduplication in DeltaGlobalCommitter."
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

    /**
     * Creates one {@link DeltaCommittable} per entry in {@code fileNames}, all sharing the same
     * {@code appId} and {@code checkpointId}. Using predetermined file names lets us recreate
     * identical committables under a different {@code appId} (Bug 2 scenario).
     */
    private List<DeltaCommittable> buildCommittablesForFileNames(
            List<String> fileNames, long checkpointId, String appId) {
        List<DeltaCommittable> result = new ArrayList<>();
        for (String fileName : fileNames) {
            DeltaPendingFile pendingFile =
                DeltaSinkTestUtils.getTestDeltaPendingFileForFileName(
                    fileName, new LinkedHashMap<>());
            result.add(new DeltaCommittable(pendingFile, appId, checkpointId));
        }
        return result;
    }
}
