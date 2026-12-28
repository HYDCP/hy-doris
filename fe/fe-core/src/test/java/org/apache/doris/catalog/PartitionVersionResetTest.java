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

package org.apache.doris.catalog;

import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.journal.local.LocalJournal;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.SetPartitionVersionOperationLog;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The commit seq that bounds the binlogs written before the version of a partition was reset, see
 * Partition#getVersionResetCommitSeq: how it is persisted, and how ADMIN SET PARTITION VERSION sets it on the master
 * and on the replay. The restore sets it too, see RestoreLineageTest.
 */
public class PartitionVersionResetTest {
    private FakeEnv fakeEnv;
    private FakeEditLog fakeEditLog;
    private Env env;
    private EditLog editLog;
    private Database db;
    private OlapTable table;
    private Partition partition;

    @BeforeEach
    public void setUp() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        env = CatalogTestUtil.createTestCatalog();
        // the logs written are verified on a mock (FakeEditLog only makes the edit log of the test catalog)
        editLog = Mockito.mock(EditLog.class);
        env.setEditLog(editLog);
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();
        FakeEnv.setEnv(env);
        db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        partition = table.getPartition(CatalogTestUtil.testPartitionId1);
    }

    private void setPartitionVersion(long version, boolean isReplay) throws Exception {
        env.setPartitionVersionInternal(db.getFullName(), table.getName(), partition.getId(), version, isReplay);
        Assertions.assertEquals(version, partition.getVisibleVersion());
    }

    @Test
    public void testPartitionWithoutBoundaryIsNotWritten() {
        // A partition that was never reset does not write the field, so the image is the same as before.
        Assertions.assertNull(partition.getVersionResetCommitSeq());
        String json = GsonUtils.GSON.toJson(partition, Partition.class);
        Assertions.assertFalse(JsonParser.parseString(json).getAsJsonObject().has("vrcs"));
        Assertions.assertNull(GsonUtils.GSON.fromJson(json, Partition.class).getVersionResetCommitSeq());

        // An image written by an old FE has no such field, the boundary is read as null.
        partition.setVersionResetCommitSeq(1234L);
        JsonObject obj = JsonParser.parseString(GsonUtils.GSON.toJson(partition, Partition.class)).getAsJsonObject();
        Assertions.assertTrue(obj.has("vrcs"));
        obj.remove("vrcs");
        Partition oldPartition = GsonUtils.GSON.fromJson(obj.toString(), Partition.class);
        Assertions.assertNull(oldPartition.getVersionResetCommitSeq());
        Assertions.assertEquals(partition.getId(), oldPartition.getId());

        // And the field is not written again once the boundary is unset.
        partition.setVersionResetCommitSeq(null);
        Assertions.assertFalse(JsonParser.parseString(GsonUtils.GSON.toJson(partition, Partition.class))
                .getAsJsonObject().has("vrcs"));
    }

    @Test
    public void testBoundaryIsPersisted() {
        partition.setVersionResetCommitSeq(1234L);

        // the image and the edit logs of a table, in the two ways they are written
        boolean oldStreaming = Config.enable_table_meta_streaming_json;
        try {
            for (boolean streaming : new boolean[] {false, true}) {
                Config.enable_table_meta_streaming_json = streaming;
                String message = "streaming: " + streaming;

                String json = GsonUtils.GSON.toJson(partition, Partition.class);
                JsonObject obj = JsonParser.parseString(json).getAsJsonObject();
                Assertions.assertEquals(1234L, obj.get("vrcs").getAsLong(), message);

                Partition read = GsonUtils.GSON.fromJson(json, Partition.class);
                Assertions.assertEquals(Long.valueOf(1234L), read.getVersionResetCommitSeq(), message);
                Assertions.assertEquals(partition.getId(), read.getId(), message);
                Assertions.assertEquals(partition.getVisibleVersion(), read.getVisibleVersion(), message);

                // as a part of its table, which is how the image writes it
                String tableJson = GsonUtils.GSON.toJson(table, Table.class);
                Table readTable = GsonUtils.GSON.fromJson(tableJson, Table.class);
                Assertions.assertEquals(Long.valueOf(1234L),
                        ((OlapTable) readTable).getPartition(partition.getId()).getVersionResetCommitSeq(), message);
            }
        } finally {
            Config.enable_table_meta_streaming_json = oldStreaming;
        }
    }

    @Test
    public void testSetPartitionVersionSetsBoundaryOnMaster() throws Exception {
        Assertions.assertNull(partition.getVersionResetCommitSeq());
        Mockito.when(editLog.logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class)))
                .thenReturn(5000L);

        setPartitionVersion(5, false);

        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());
        Mockito.verify(editLog).logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class));
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
    }

    // The next reset replaces the boundary, it is after the earlier one. A version that is not lower is a reset
    // too: the binlogs before it carry the versions of the data it replaces, which may not be the versions it has now.
    @Test
    public void testSetPartitionVersionMovesBoundary() throws Exception {
        Mockito.when(editLog.logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class)))
                .thenReturn(5000L);
        setPartitionVersion(5, false);
        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());

        Mockito.when(editLog.logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class)))
                .thenReturn(6000L);
        setPartitionVersion(3, false);
        Assertions.assertEquals(Long.valueOf(6000L), partition.getVersionResetCommitSeq());

        Mockito.when(editLog.logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class)))
                .thenReturn(7000L);
        setPartitionVersion(10, false);
        Assertions.assertEquals(Long.valueOf(7000L), partition.getVersionResetCommitSeq());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
    }

    private Partition addPartition(long id) {
        Partition p = new Partition(id, "p" + id, new MaterializedIndex(id + 100000L,
                MaterializedIndex.IndexState.NORMAL), new RandomDistributionInfo(1));
        table.addPartition(p);
        return p;
    }

    @Test
    public void testSetPartitionVersionKeepsOtherPartitions() throws Exception {
        Partition other = addPartition(80001L);
        Mockito.when(editLog.logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class)))
                .thenReturn(5000L);

        setPartitionVersion(5, false);

        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());
        Assertions.assertNull(other.getVersionResetCommitSeq());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
    }

    // The replay via EditLog.loadJournal passes the exact logId of OP_SET_PARTITION_VERSION so master and follower
    // record the identical boundary. The 1-arg replay overload falls back to replayedJournalId. Neither reads
    // EditLog.getMaxJournalId().
    @Test
    public void testReplaySetPartitionVersionSetsBoundary() throws Exception {
        AtomicLong replayedJournalId = Deencapsulation.getField(env, "replayedJournalId");
        replayedJournalId.set(4999L);

        SetPartitionVersionOperationLog log = new SetPartitionVersionOperationLog(
                db.getFullName(), table.getName(), partition.getId(), 5);
        JournalEntity entity = new JournalEntity();
        entity.setOpCode(OperationType.OP_SET_PARTITION_VERSION);
        entity.setData(log);
        EditLog.loadJournal(env, 5000L, entity);

        Assertions.assertEquals(5, partition.getVisibleVersion());
        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());

        replayedJournalId.set(5999L);
        env.replaySetPartitionVersion(new SetPartitionVersionOperationLog(
                db.getFullName(), table.getName(), partition.getId(), 3));
        Assertions.assertEquals(Long.valueOf(5999L), partition.getVersionResetCommitSeq());

        replayedJournalId.set(6999L);
        setPartitionVersion(2, true);
        Assertions.assertEquals(Long.valueOf(6999L), partition.getVersionResetCommitSeq());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
        Mockito.verify(editLog, Mockito.never()).logSetPartitionVersion(Mockito.any());
    }

    // Verify EditLog tracks lastWrittenJournalId and ADMIN SET PARTITION VERSION gets the exact logId
    // even when Journal.getMaxJournalId() returns -1 (BDBJE error), a lagged dbNumberName - 1 (50k behind),
    // or 0 (LocalJournal).
    @Test
    public void testSetPartitionVersionAndLastKnownJournalIdIgnoreGetMaxJournalId() throws Exception {
        boolean oldBatch = Config.enable_batch_editlog;
        try {
            Config.enable_batch_editlog = false;

            // Case 1: Journal whose getMaxJournalId() returns -1 or lags 50,000 behind real logId.
            AtomicLong nextId = new AtomicLong(100001L);
            AtomicLong reportedMax = new AtomicLong(-1L);
            Journal laggingJournal = Mockito.mock(Journal.class);
            Mockito.when(laggingJournal.write(Mockito.anyShort(), Mockito.any(Writable.class)))
                    .thenAnswer(inv -> nextId.getAndIncrement());
            Mockito.when(laggingJournal.write(Mockito.any(JournalBatch.class)))
                    .thenAnswer(inv -> {
                        JournalBatch b = inv.getArgument(0);
                        return nextId.getAndAdd(b.getJournalEntities().size());
                    });
            Mockito.when(laggingJournal.getMaxJournalId()).thenAnswer(inv -> reportedMax.get());

            EditLog realEditLog = new EditLog("test-node");
            Deencapsulation.setField(realEditLog, "journal", laggingJournal);
            Deencapsulation.setField(realEditLog, "numTransactions", new AtomicLong(0L));
            Deencapsulation.setField(realEditLog, "totalTimeTransactions", new AtomicLong(0L));
            env.setEditLog(realEditLog);
            AtomicLong replayedJournalId = Deencapsulation.getField(env, "replayedJournalId");
            replayedJournalId.set(100000L);

            // Before any write after failover, getLastKnownJournalId() reflects replayedJournalId.
            Assertions.assertEquals(100000L, env.getLastKnownJournalId());

            // Simulate a pre-reset journal write (logId 100001), while getMaxJournalId() returns -1.
            realEditLog.logSaveTransactionId(1L);
            Assertions.assertEquals(100001L, realEditLog.getLastWrittenJournalId());
            Assertions.assertEquals(100001L, env.getLastKnownJournalId());

            // Simulate BDBJE dbNumberName - 1 lag (50,000 behind).
            reportedMax.set(50000L);
            setPartitionVersion(5, false);
            Assertions.assertEquals(Long.valueOf(100002L), partition.getVersionResetCommitSeq());
            Assertions.assertEquals(100002L, env.getLastKnownJournalId());
            Mockito.verify(laggingJournal, Mockito.never()).getMaxJournalId();

            // Also verify batch editlog queue flush updates lastWrittenJournalId before waking callers.
            Config.enable_batch_editlog = true;
            BlockingQueue<Object> queue = new LinkedBlockingQueue<>();
            Deencapsulation.setField(realEditLog, "logEditQueue", queue);
            Thread flusher = new Thread(() -> {
                while (realEditLog.getLastWrittenJournalId() < 100003L) {
                    Deencapsulation.invoke(realEditLog, "flushEditLog");
                }
            });
            flusher.start();
            setPartitionVersion(6, false);
            flusher.join(5000L);
            Assertions.assertFalse(flusher.isAlive());
            Assertions.assertEquals(Long.valueOf(100003L), partition.getVersionResetCommitSeq());
            Assertions.assertEquals(100003L, realEditLog.getLastWrittenJournalId());
            Assertions.assertEquals(100003L, env.getLastKnownJournalId());
            Mockito.verify(laggingJournal, Mockito.never()).getMaxJournalId();
            Config.enable_batch_editlog = false;

            // Case 2: LocalJournal (whose getMaxJournalId() always returns 0).
            Path tempDir = Files.createTempDirectory("doris-local-journal-vrcs-test");
            try {
                LocalJournal localJournal = new LocalJournal(tempDir.toString());
                localJournal.open();
                Assertions.assertEquals(0L, localJournal.getMaxJournalId());
                EditLog localEditLog = new EditLog("test-local");
                Deencapsulation.setField(localEditLog, "journal", localJournal);
                Deencapsulation.setField(localEditLog, "numTransactions", new AtomicLong(0L));
                Deencapsulation.setField(localEditLog, "totalTimeTransactions", new AtomicLong(0L));
                env.setEditLog(localEditLog);
                replayedJournalId.set(0L);

                localEditLog.logSaveTransactionId(2L);
                long preResetSeq = env.getLastKnownJournalId();
                Assertions.assertTrue(preResetSeq > 0L);

                setPartitionVersion(3, false);
                Assertions.assertTrue(partition.getVersionResetCommitSeq() > preResetSeq);
                Assertions.assertEquals(Long.valueOf(localEditLog.getLastWrittenJournalId()),
                        partition.getVersionResetCommitSeq());
                localJournal.close();
            } finally {
                Files.walk(tempDir)
                        .sorted((a, b) -> b.compareTo(a))
                        .forEach(p -> p.toFile().delete());
            }
        } finally {
            Config.enable_batch_editlog = oldBatch;
        }
    }

    // The partition that does not exist is not reset: there is nothing to set.
    @Test
    public void testSetPartitionVersionOfMissingPartition() throws Exception {
        Assertions.assertEquals(-1, env.setPartitionVersionInternal(
                db.getFullName(), table.getName(), 987654321L, 5, false));
        Assertions.assertNull(partition.getVersionResetCommitSeq());
    }

    @Test
    public void testRestoreEpochPersistenceAndCompatibility() {
        // Never overwritten by a non-atomic restore: null is omitted from JSON.
        Assertions.assertNull(partition.getRestoreEpoch());
        String emptyJson = GsonUtils.GSON.toJson(partition, Partition.class);
        Assertions.assertFalse(JsonParser.parseString(emptyJson).getAsJsonObject().has("rse"));
        Assertions.assertNull(GsonUtils.GSON.fromJson(emptyJson, Partition.class).getRestoreEpoch());

        partition.setRestoreEpoch(5000L);
        boolean oldStreaming = Config.enable_table_meta_streaming_json;
        try {
            for (boolean streaming : new boolean[] {false, true}) {
                Config.enable_table_meta_streaming_json = streaming;
                String message = "streaming: " + streaming;

                String json = GsonUtils.GSON.toJson(partition, Partition.class);
                JsonObject obj = JsonParser.parseString(json).getAsJsonObject();
                Assertions.assertEquals(5000L, obj.get("rse").getAsLong(), message);

                Partition read = GsonUtils.GSON.fromJson(json, Partition.class);
                Assertions.assertEquals(Long.valueOf(5000L), read.getRestoreEpoch(), message);

                String tableJson = GsonUtils.GSON.toJson(table, Table.class);
                Table readTable = GsonUtils.GSON.fromJson(tableJson, Table.class);
                Assertions.assertEquals(Long.valueOf(5000L),
                        ((OlapTable) readTable).getPartition(partition.getId()).getRestoreEpoch(), message);

                // Legacy image without "rse" deserializes as null.
                obj.remove("rse");
                Assertions.assertNull(GsonUtils.GSON.fromJson(obj.toString(), Partition.class).getRestoreEpoch(),
                        message);
            }
        } finally {
            Config.enable_table_meta_streaming_json = oldStreaming;
        }
    }
}
