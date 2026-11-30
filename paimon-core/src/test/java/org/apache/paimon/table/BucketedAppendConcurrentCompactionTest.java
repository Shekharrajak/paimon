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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for concurrent minor and full compaction on a bucketed append table. */
class BucketedAppendConcurrentCompactionTest extends TableTestBase {

    private FileStoreTable table;

    @BeforeEach
    void createBucketedTable() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("dt", DataTypes.DATE())
                        .column("id", DataTypes.INT())
                        .partitionKeys("dt")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
                        .build(),
                false);
        table = getTableDefault();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOverlappingCompactionsRejectStaleCommitOnReplay(boolean fullCommitsFirst)
            throws Exception {
        append(1, 1, 2, 3);
        long baseSnapshot = table.snapshotManager().latestSnapshotId();
        String minor = "minor";
        String full = "full";
        CommitMessageImpl minorMessage = prepareCompaction(minor, 1, false);
        CommitMessageImpl fullMessage = prepareCompaction(full, 1, true);
        assertThat(inputFiles(minorMessage)).hasSize(2).isSubsetOf(inputFiles(fullMessage));
        assertThat(inputFiles(fullMessage)).hasSize(3);

        String winner = fullCommitsFirst ? full : minor;
        String loser = fullCommitsFirst ? minor : full;
        CommitMessageImpl winningMessage = fullCommitsFirst ? fullMessage : minorMessage;
        CommitMessageImpl staleMessage = fullCommitsFirst ? minorMessage : fullMessage;
        commit(winner, winningMessage);
        assertCompactSnapshot(baseSnapshot + 1, winner);

        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> commit(loser, staleMessage))
                    .hasMessageContaining("File deletion conflicts detected!")
                    .hasStackTraceContaining("Trying to delete file");
            assertThat(table.snapshotManager().latestSnapshotId()).isEqualTo(baseSnapshot + 1);
        }

        // Add an eligible file even when full compaction has already merged all three inputs.
        append(1, 4);
        long retryBaseSnapshot = table.snapshotManager().latestSnapshotId();
        String retry = "retry";
        CommitMessageImpl replanned = prepareCompaction(retry, 1, !fullCommitsFirst);
        assertThat(inputFiles(replanned))
                .isNotEmpty()
                .doesNotContainAnyElementsOf(inputFiles(winningMessage));
        commit(retry, replanned);

        assertCompactSnapshot(retryBaseSnapshot + 1, retry);
        assertThat(read(table))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 1),
                        GenericRow.of(1, 2),
                        GenericRow.of(1, 3),
                        GenericRow.of(1, 4));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompactionsOnDifferentPartitionsCommitInEitherOrder(boolean fullCommitsFirst)
            throws Exception {
        append(1, 1, 2, 3);
        append(2, 4, 5, 6);
        long baseSnapshot = table.snapshotManager().latestSnapshotId();
        String minor = "minor";
        String full = "full";
        CommitMessageImpl minorMessage = prepareCompaction(minor, 1, false);
        CommitMessageImpl fullMessage = prepareCompaction(full, 2, true);

        if (fullCommitsFirst) {
            commit(full, fullMessage);
            commit(minor, minorMessage);
        } else {
            commit(minor, minorMessage);
            commit(full, fullMessage);
        }

        assertCompactSnapshot(baseSnapshot + 1, fullCommitsFirst ? full : minor);
        assertCompactSnapshot(baseSnapshot + 2, fullCommitsFirst ? minor : full);
        assertThat(read(table))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 1),
                        GenericRow.of(1, 2),
                        GenericRow.of(1, 3),
                        GenericRow.of(2, 4),
                        GenericRow.of(2, 5),
                        GenericRow.of(2, 6));
    }

    private void append(int partition, int... keys) throws Exception {
        StreamWriteBuilder builder =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "true"))
                        .newStreamWriteBuilder();
        try (StreamTableWrite write = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            for (int key : keys) {
                write.write(GenericRow.of(partition, key));
                commit.commit(key, write.prepareCommit(true, key));
            }
        }
    }

    private CommitMessageImpl prepareCompaction(String commitUser, int partition, boolean full)
            throws Exception {
        try (BatchTableWrite write = table.newWrite(commitUser)) {
            write.compact(BinaryRow.singleColumn(partition), 0, full);
            List<CommitMessage> messages = write.prepareCommit();
            assertThat(messages).hasSize(1);
            return (CommitMessageImpl) messages.get(0);
        }
    }

    private List<String> inputFiles(CommitMessageImpl message) {
        return message.compactIncrement().compactBefore().stream()
                .map(DataFileMeta::fileName)
                .collect(toList());
    }

    private void commit(String commitUser, CommitMessageImpl message) throws Exception {
        try (TableCommitImpl commit = table.newCommit(commitUser)) {
            commit.commit(BatchWriteBuilder.COMMIT_IDENTIFIER, singletonList(message));
        }
    }

    private void assertCompactSnapshot(long id, String commitUser) {
        Snapshot snapshot = table.snapshotManager().snapshot(id);
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(snapshot.commitUser()).isEqualTo(commitUser);
    }
}
