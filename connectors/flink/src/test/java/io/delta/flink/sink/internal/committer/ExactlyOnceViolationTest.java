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
import java.util.stream.Collectors;

import io.delta.flink.sink.internal.DeltaSinkInternal;
import io.delta.flink.sink.internal.committables.DeltaCommittable;
import io.delta.flink.sink.internal.committables.DeltaGlobalCommittable;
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
