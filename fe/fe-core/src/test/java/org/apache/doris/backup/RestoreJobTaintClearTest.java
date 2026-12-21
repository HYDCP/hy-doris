// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.backup;

import org.apache.doris.alter.IndexChangeJob;
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.SerializedJournalEntity;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/** The clear of the taint of the partitions a non-atomic restore downloads, where it logs the DOWNLOAD state. */
public class RestoreJobTaintClearTest {
    private FakeEnv fakeEnv;
    private FakeEditLog fakeEditLog;
    private Env env;
    private Database db;
    private OlapTable table1;
    private OlapTable table2;
    private Partition part1;
    private Partition part2;
    // the write locks the master holds while it logs the DOWNLOAD state: "table1", "table2"
    private List<String> lockedWhileLogging;
    // the DOWNLOAD journals, as they are handed to the EditLog
    private List<Writable> journals;

    @BeforeEach
    public void setUp() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        env = CatalogTestUtil.createTestCatalog();
        env.setEditLog(Mockito.mock(EditLog.class));
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();
        FakeEnv.setEnv(env);
        FakeEnv.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        table1 = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        table2 = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        part1 = table1.getPartition(CatalogTestUtil.testPartitionId1);
        part2 = table2.getPartition(CatalogTestUtil.testPartitionId2);
        lockedWhileLogging = new CopyOnWriteArrayList<>();
        journals = new CopyOnWriteArrayList<>();
        logDownloadJournal(() -> { });
    }

    // Like the EditLog: the journal has its place in the log once it is queued (afterQueued), then it is written,
    // which runs whileWritten.
    private void logDownloadJournal(Runnable whileWritten) {
        Mockito.doAnswer(invocation -> {
            journals.add(invocation.getArgument(0));
            ((Runnable) invocation.getArgument(1)).run();
            if (table1.isWriteLockHeldByCurrentThread()) {
                lockedWhileLogging.add("table1");
            }
            if (table2.isWriteLockHeldByCurrentThread()) {
                lockedWhileLogging.add("table2");
            }
            whileWritten.run();
            return null;
        }).when(env.getEditLog()).logRestoreJob(Mockito.any(Writable.class), Mockito.any(Runnable.class));
    }

    // a non-atomic restore that overwrites the partitions of both tables, its snapshots all made
    private RestoreJob newJob() {
        BackupJobInfo jobInfo = new BackupJobInfo();
        RestoreJob job = new RestoreJob("label", "2026-11-30 00:00:00", db.getId(), db.getFullName(), jobInfo, false,
                new ReplicaAllocation((short) 1), 100000L, -1, false, false, false, false, false, false, false, env,
                1L);
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo
                = Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(table1.getId(), part1.getId(), part1.getVisibleVersion());
        restoredVersionInfo.put(table2.getId(), part2.getId(), part2.getVisibleVersion());
        Deencapsulation.setField(job, "backupMeta", new BackupMeta(Lists.newArrayList(), Lists.newArrayList()));
        return job;
    }

    // what a follower reads from the only DOWNLOAD journal, serialized now like the flusher does after the log
    private RestoreJob readDownloadJournal() throws Exception {
        Assertions.assertEquals(1, journals.size());
        DataOutputBuffer buffer = new DataOutputBuffer();
        journals.get(0).write(buffer);
        return (RestoreJob) AbstractJob.read(
                new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength())));
    }

    private static Set<Long> taintCleared(RestoreJob job) {
        return Deencapsulation.getField(job, "taintClearedPartitionIds");
    }

    @Test
    public void testNoTableIsLockedWhileLoggingWithoutTaint() throws Exception {
        RestoreJob job = newJob();
        job.waitingAllSnapshotsFinished();
        Assertions.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        // the job serializes the journal itself, and no table write lock is held while it waits for the log
        Assertions.assertTrue(journals.get(0) instanceof SerializedJournalEntity);
        Assertions.assertTrue(lockedWhileLogging.isEmpty(), lockedWhileLogging.toString());
        Assertions.assertTrue(taintCleared(job).isEmpty());
        RestoreJob replayed = readDownloadJournal();
        Assertions.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, replayed.getState());
        Assertions.assertTrue(taintCleared(replayed).isEmpty());
    }

    @Test
    public void testOnlyTheTablesWithATaintAreLockedWhileLogging() throws Exception {
        PartitionStateToken.taint(part1);
        RestoreJob job = newJob();
        job.waitingAllSnapshotsFinished();
        // the clear and the log are ordered against an operation that taints part1: table1 is locked until logged.
        // The journal is the job itself, serialized after the clear.
        Assertions.assertSame(job, journals.get(0));
        Assertions.assertEquals(Lists.newArrayList("table1"), lockedWhileLogging);
        Assertions.assertFalse(table1.isWriteLockHeldByCurrentThread());
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        Assertions.assertNull(PartitionStateToken.effective(part1));
        Assertions.assertEquals(Sets.newHashSet(part1.getId()), taintCleared(job));
        Assertions.assertEquals(Sets.newHashSet(part1.getId()), taintCleared(readDownloadJournal()));
    }

    @Test
    public void testReplayClearsOnlyThePartitionsTheMasterCleared() throws Exception {
        PartitionStateToken.taint(part1);
        RestoreJob job = newJob();
        // an operation taints part2 after the master looked at table2 and logs before the DOWNLOAD state: the
        // master keeps the taint of part2
        logDownloadJournal(() -> PartitionStateToken.taint(part2));
        job.waitingAllSnapshotsFinished();
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        Assertions.assertTrue(PartitionStateToken.isTainted(part2));

        // a follower replays the taint of part1, the taint of part2, then the DOWNLOAD state
        RestoreJob replayed = readDownloadJournal();
        PartitionStateToken.taint(part1);
        replayed.replayClearTaintOfDownloadedPartitions(db);
        // the same as the master
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        Assertions.assertNull(PartitionStateToken.effective(part1));
        Assertions.assertTrue(PartitionStateToken.isTainted(part2));
    }

    // What a frontend that started from its image has of an inverted index job that was not done: the id of the job
    // pending in the state token of the partition, and no job (the jobs are not in the image). Nothing is kept from a
    // backup while it is pending, and a download of the partition as a whole clears it as it clears a taint.
    @Test
    public void testTheDownloadClearsTheIndexChangeJobsPendingInTheTokenAsATaint() throws Exception {
        PartitionStateToken.addPendingIndexJob(part1, 11L);
        PartitionStateToken.addPendingIndexJob(part1, 12L);
        // as the image of the frontend has it
        String image = GsonUtils.GSON.toJson(part1.getStateToken());
        Assertions.assertTrue(image.contains("\"pij\":[11,12]"), image);
        part1.setStateToken(GsonUtils.GSON.fromJson(image, PartitionStateToken.class));
        Assertions.assertEquals(Sets.newHashSet(11L, 12L), PartitionStateToken.getPendingIndexJobIds(part1));
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        RestoreJob job = newJob();
        job.waitingAllSnapshotsFinished();
        // ordered against an operation that changes the token, as a taint is: table1 is locked until logged
        Assertions.assertSame(job, journals.get(0));
        Assertions.assertEquals(Lists.newArrayList("table1"), lockedWhileLogging);
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(part1));
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        Assertions.assertNull(PartitionStateToken.effective(part1));
        Assertions.assertEquals(Sets.newHashSet(part1.getId()), taintCleared(job));
        Assertions.assertEquals(Sets.newHashSet(part1.getId()), taintCleared(readDownloadJournal()));

        // a follower has the ids by the logs of the creation of the jobs, or by its image, and clears them too
        RestoreJob replayed = readDownloadJournal();
        PartitionStateToken.addPendingIndexJob(part1, 11L);
        PartitionStateToken.addPendingIndexJob(part1, 12L);
        replayed.replayClearTaintOfDownloadedPartitions(db);
        Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(part1));
        Assertions.assertFalse(PartitionStateToken.isTainted(part1));
        // the other partition, which had none, is not touched
        Assertions.assertNull(part2.getStateToken());
    }

    // a restore that does not download the partition keeps what it has, a job that is pending included
    @Test
    public void testTheIndexChangeJobsPendingInTheTokenOfAPartitionThatIsNotDownloadedAreKept() throws Exception {
        PartitionStateToken.addPendingIndexJob(part2, 21L);
        RestoreJob job = newJob();
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo
                = Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.remove(table2.getId(), part2.getId());
        job.waitingAllSnapshotsFinished();
        Assertions.assertTrue(lockedWhileLogging.isEmpty(), lockedWhileLogging.toString());
        Assertions.assertTrue(taintCleared(job).isEmpty());
        Assertions.assertEquals(Sets.newHashSet(21L), PartitionStateToken.getPendingIndexJobIds(part2));
    }

    @Test
    public void testReplayOfALogWithoutClearedPartitionsKeepsTheTaints() throws Exception {
        RestoreJob job = newJob();
        job.waitingAllSnapshotsFinished();
        RestoreJob replayed = readDownloadJournal();
        PartitionStateToken.taint(part1);
        PartitionStateToken.taint(part2);
        replayed.replayClearTaintOfDownloadedPartitions(db);
        Assertions.assertTrue(PartitionStateToken.isTainted(part1));
        Assertions.assertTrue(PartitionStateToken.isTainted(part2));
    }

    @Test
    public void testTheDownloadDoesNotClearPendingIndexJobWhileIndexChangeJobIsUnfinished() throws Exception {
        // part1 has a live unfinished IndexChangeJob in SchemaChangeHandler; part2 has an orphaned pij left over
        // from an earlier FE restart (no live job). Downloading both must preserve part1's pij and clear part2's.
        IndexChangeJob liveJob = new IndexChangeJob();
        Deencapsulation.setField(liveJob, "jobId", 31L);
        Deencapsulation.setField(liveJob, "dbId", db.getId());
        Deencapsulation.setField(liveJob, "tableId", table1.getId());
        Deencapsulation.setField(liveJob, "tableName", table1.getName());
        liveJob.setPartitionId(part1.getId());
        env.getSchemaChangeHandler().getIndexChangeJobs().put(liveJob.getJobId(), liveJob);
        try {
            PartitionStateToken.addPendingIndexJob(part1, 31L);
            PartitionStateToken.addPendingIndexJob(part2, 41L);

            RestoreJob job = newJob();
            job.waitingAllSnapshotsFinished();

            Assertions.assertEquals(Lists.newArrayList("table2"), lockedWhileLogging);
            Assertions.assertEquals(Sets.newHashSet(31L), PartitionStateToken.getPendingIndexJobIds(part1));
            Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(part2));
            Assertions.assertEquals(Sets.newHashSet(part2.getId()), taintCleared(job));
            Assertions.assertEquals(Sets.newHashSet(part2.getId()), taintCleared(readDownloadJournal()));

            // Follower replay clears only part2 and preserves part1's pending index job id.
            RestoreJob replayed = readDownloadJournal();
            PartitionStateToken.addPendingIndexJob(part2, 41L);
            replayed.replayClearTaintOfDownloadedPartitions(db);
            Assertions.assertEquals(Sets.newHashSet(31L), PartitionStateToken.getPendingIndexJobIds(part1));
            Assertions.assertFalse(PartitionStateToken.hasPendingIndexJob(part2));
        } finally {
            env.getSchemaChangeHandler().getIndexChangeJobs().remove(liveJob.getJobId());
        }
    }
}
