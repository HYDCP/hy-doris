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
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.SetPartitionVersionOperationLog;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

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
        Mockito.when(editLog.getMaxJournalId()).thenReturn(5000L);

        setPartitionVersion(5, false);

        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());
        Mockito.verify(editLog).logSetPartitionVersion(Mockito.any(SetPartitionVersionOperationLog.class));
    }

    // The next reset replaces the boundary, it is after the earlier one. A version that is not lower is a reset
    // too: the binlogs before it carry the versions of the data it replaces, which may not be the versions it has now.
    @Test
    public void testSetPartitionVersionMovesBoundary() throws Exception {
        Mockito.when(editLog.getMaxJournalId()).thenReturn(5000L);
        setPartitionVersion(5, false);
        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());

        Mockito.when(editLog.getMaxJournalId()).thenReturn(6000L);
        setPartitionVersion(3, false);
        Assertions.assertEquals(Long.valueOf(6000L), partition.getVersionResetCommitSeq());

        Mockito.when(editLog.getMaxJournalId()).thenReturn(7000L);
        setPartitionVersion(10, false);
        Assertions.assertEquals(Long.valueOf(7000L), partition.getVersionResetCommitSeq());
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
        Mockito.when(editLog.getMaxJournalId()).thenReturn(5000L);

        setPartitionVersion(5, false);

        Assertions.assertEquals(Long.valueOf(5000L), partition.getVersionResetCommitSeq());
        Assertions.assertNull(other.getVersionResetCommitSeq());
    }

    // The replay takes the journal replayed last: the journal of this reset is being replayed, and the binlogs written
    // before it have their journals before it. The edit log is not touched.
    @Test
    public void testReplaySetPartitionVersionSetsBoundary() throws Exception {
        AtomicLong replayedJournalId = Deencapsulation.getField(env, "replayedJournalId");
        replayedJournalId.set(4999L);

        env.replaySetPartitionVersion(new SetPartitionVersionOperationLog(
                db.getFullName(), table.getName(), partition.getId(), 5));

        Assertions.assertEquals(5, partition.getVisibleVersion());
        Assertions.assertEquals(Long.valueOf(4999L), partition.getVersionResetCommitSeq());

        replayedJournalId.set(5999L);
        setPartitionVersion(3, true);
        Assertions.assertEquals(Long.valueOf(5999L), partition.getVersionResetCommitSeq());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
        Mockito.verify(editLog, Mockito.never()).logSetPartitionVersion(Mockito.any());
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
