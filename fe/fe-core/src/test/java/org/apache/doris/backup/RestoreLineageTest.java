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

import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.ShowRestoreStmt;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.backup.RestoreReuseShadowStats.L0Verdict;
import org.apache.doris.binlog.BinlogGcer;
import org.apache.doris.binlog.BinlogTestUtils;
import org.apache.doris.binlog.BinlogTombstone;
import org.apache.doris.binlog.TableBinlog;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.RestoreLineage;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.BinlogGcTask;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TMoveDirReq;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTabletGcBinlogInfo;
import org.apache.doris.thrift.TTaskType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class RestoreLineageTest {
    private static final long SRC_DB_ID = 1000;
    private static final long SRC_TBL_ID = 2000;
    private static final long SRC_P1_ID = 3001;
    private static final long SRC_P2_ID = 3002;
    private static final long SRC_P1_VERSION = 10;
    private static final long SRC_P2_VERSION = 20;
    private static final long SRC_COMMIT_SEQ = 500;
    private static final long BACKUP_TIME = 1700000000000L;
    private static final long RESTORE_TIME = 1800000000000L;
    private static final RestoreLineage STALE = new RestoreLineage(7, 7, 7, 7, 7, 7, 7);
    private static final int REUSE_ESTIMATE_COLUMN = ShowRestoreStmt.TITLE_NAMES.indexOf("ReuseEstimate");

    private final Env env = Mockito.mock(Env.class);
    private final InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
    private final EditLog editLog = Mockito.mock(EditLog.class);
    private MockedStatic<Env> mockedEnvStatic;

    private Database db;
    private OlapTable tbl2;
    private BackupJobInfo jobInfo;
    private RestoreJob job;

    @BeforeEach
    public void setUp() throws Exception {
        db = CatalogMocker.mockDb();
        tbl2 = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_ID);
        // The mocked table is an aggregate table, which partition level reuse does not cover.
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);

        mockedEnvStatic = Mockito.mockStatic(Env.class);
        mockedEnvStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeConstants.meta_version);
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(db);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        AtomicLong nextId = new AtomicLong(90000);
        Mockito.when(env.getNextId()).thenAnswer(inv -> nextId.getAndIncrement());

        // the backup of test_tbl2 (p1, p2), taken in the source cluster.
        jobInfo = new BackupJobInfo();
        jobInfo.name = "snapshot_1";
        jobInfo.backupTime = BACKUP_TIME;
        jobInfo.dbId = SRC_DB_ID;
        jobInfo.dbName = "src_db";
        jobInfo.success = true;
        jobInfo.tableCommitSeqMap = Maps.newHashMap();
        jobInfo.tableCommitSeqMap.put(SRC_TBL_ID, SRC_COMMIT_SEQ);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = SRC_TBL_ID;
        tblInfo.partitions.put(CatalogMocker.TEST_PARTITION1_NAME, partInfo(SRC_P1_ID, SRC_P1_VERSION));
        tblInfo.partitions.put(CatalogMocker.TEST_PARTITION2_NAME, partInfo(SRC_P2_ID, SRC_P2_VERSION));
        jobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL2_NAME, tblInfo);

        job = newJob(jobInfo, null, false);
    }

    @AfterEach
    public void tearDown() {
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
    }

    private static BackupPartitionInfo partInfo(long id, long version) {
        BackupPartitionInfo partInfo = new BackupPartitionInfo();
        partInfo.id = id;
        partInfo.version = version;
        return partInfo;
    }

    private RestoreJob newJob(BackupJobInfo info, BackupMeta backupMeta, boolean isAtomicRestore) {
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info, false,
                new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false,
                isAtomicRestore, false, env, 20000, backupMeta);
    }

    private static RestoreLineage expectedLineage(long srcPartId, long srcVersion, long restoreTime) {
        return new RestoreLineage(SRC_DB_ID, SRC_TBL_ID, srcPartId, srcVersion, SRC_COMMIT_SEQ, BACKUP_TIME,
                restoreTime);
    }

    private static RestoreLineage expectedLineage(long srcPartId, long srcVersion) {
        return expectedLineage(srcPartId, srcVersion, RESTORE_TIME);
    }

    // The backup meta of test_tbl2: a deep copy of the source table, carrying the source's lineage.
    private BackupMeta backupMetaWithStaleLineage() {
        OlapTable remoteTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        for (Partition part : remoteTbl.getPartitions()) {
            part.setRestoreLineage(STALE);
        }
        List<Table> tbls = Lists.newArrayList(remoteTbl);
        List<Resource> resources = Lists.newArrayList();
        return new BackupMeta(tbls, resources);
    }

    private OlapTable currentTbl2() {
        return (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
    }

    private Partition p1() {
        return tbl2.getPartition(CatalogMocker.TEST_PARTITION1_NAME);
    }

    private Partition p2() {
        return tbl2.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
    }

    private static RestoreJob writeAndRead(RestoreJob restoreJob) throws Exception {
        Path path = Files.createTempFile("restoreJob", "tmp");
        try {
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(path))) {
                restoreJob.write(out);
            }
            try (DataInputStream in = new DataInputStream(Files.newInputStream(path))) {
                return RestoreJob.read(in);
            }
        } finally {
            Files.delete(path);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Persistence of the lineage
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testLineageSerializedFormat() {
        // The serialized names are persisted in the image, they must never change.
        RestoreLineage lineage = new RestoreLineage(1, 2, 3, 4, 5, 6, 7);
        String json = GsonUtils.GSON.toJson(lineage);
        Assertions.assertEquals("{\"db\":1,\"tbl\":2,\"part\":3,\"ver\":4,\"seq\":5,\"bt\":6,\"rt\":7}", json);
        Assertions.assertEquals(lineage, GsonUtils.GSON.fromJson(json, RestoreLineage.class));
        // the cluster id of the source is written only if known
        RestoreLineage withCluster = new RestoreLineage(1, 2, 3, 4, 5, 6, 7, 8);
        String clusterJson = GsonUtils.GSON.toJson(withCluster);
        Assertions.assertEquals("{\"db\":1,\"tbl\":2,\"part\":3,\"ver\":4,\"seq\":5,\"bt\":6,\"rt\":7,"
                + "\"cid\":8}", clusterJson);
        Assertions.assertEquals(withCluster, GsonUtils.GSON.fromJson(clusterJson, RestoreLineage.class));
        Assertions.assertNotEquals(lineage, withCluster);
    }

    @Test
    public void testPartitionGsonRoundTrip() {
        Partition part = p1();
        RestoreLineage lineage = expectedLineage(SRC_P1_ID, SRC_P1_VERSION);
        part.setRestoreLineage(lineage);

        String json = GsonUtils.GSON.toJson(part, Partition.class);
        JsonObject obj = JsonParser.parseString(json).getAsJsonObject();
        Assertions.assertTrue(obj.has("rl"));

        Partition readPart = GsonUtils.GSON.fromJson(json, Partition.class);
        Assertions.assertEquals(lineage, readPart.getRestoreLineage());
        Assertions.assertEquals(part.getId(), readPart.getId());
        Assertions.assertEquals(part.getVisibleVersion(), readPart.getVisibleVersion());
    }

    @Test
    public void testPartitionGsonWithoutLineage() {
        // A partition that was never restored does not write the field, so the format is unchanged.
        Partition part = p1();
        Assertions.assertNull(part.getRestoreLineage());
        String json = GsonUtils.GSON.toJson(part, Partition.class);
        Assertions.assertFalse(JsonParser.parseString(json).getAsJsonObject().has("rl"));
        Assertions.assertNull(GsonUtils.GSON.fromJson(json, Partition.class).getRestoreLineage());

        // An image written by an old FE has no such field, the lineage is read as null.
        part.setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        JsonObject obj = JsonParser.parseString(GsonUtils.GSON.toJson(part, Partition.class)).getAsJsonObject();
        obj.remove("rl");
        Partition oldPart = GsonUtils.GSON.fromJson(obj.toString(), Partition.class);
        Assertions.assertNull(oldPart.getRestoreLineage());
        Assertions.assertEquals(part.getId(), oldPart.getId());
    }

    @Test
    public void testPartitionGsonIgnoresUnknownFields() {
        // An old FE reading an image of a new FE ignores the fields it does not know, which is what the
        // lineage field relies on. Simulate it with fields unknown to this FE, both at the partition level
        // and inside the lineage.
        Partition part = p1();
        part.setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        JsonObject obj = JsonParser.parseString(GsonUtils.GSON.toJson(part, Partition.class)).getAsJsonObject();
        JsonObject unknown = new JsonObject();
        unknown.addProperty("x", 1);
        obj.add("unknown_field", unknown);
        obj.getAsJsonObject("rl").addProperty("unknown_sub_field", "abc");

        Partition readPart = GsonUtils.GSON.fromJson(obj.toString(), Partition.class);
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION), readPart.getRestoreLineage());
    }

    @Test
    public void testLineageAndEstimateRoundTripWithStreamingJson() throws Exception {
        // This branch can (de)serialize the table meta and the backup/restore jobs with a streaming adapter.
        // The lineage and the reuse estimate must be written in the same format and read back in both modes.
        Partition part = p1();
        RestoreLineage lineage = expectedLineage(SRC_P1_ID, SRC_P1_VERSION);
        part.setRestoreLineage(lineage);
        RestoreReuseShadowStats stats = new RestoreReuseShadowStats();
        stats.add(L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.NONE, 100);
        stats.add(L0Verdict.NO_LINEAGE, RestoreReuseShadowStats.Unsupported.NONE, 0);
        Deencapsulation.setField(job, "reuseShadowStats", stats);

        boolean oldTableMetaStreaming = Config.enable_table_meta_streaming_json;
        boolean oldJobStreaming = Config.enable_backup_restore_job_streaming_json;
        try {
            for (boolean streaming : new boolean[] {false, true}) {
                Config.enable_table_meta_streaming_json = streaming;
                Config.enable_backup_restore_job_streaming_json = streaming;

                String json = GsonUtils.GSON.toJson(part, Partition.class);
                JsonObject rl = JsonParser.parseString(json).getAsJsonObject().getAsJsonObject("rl");
                Assertions.assertEquals(GsonUtils.GSON.toJson(lineage), rl.toString());
                Assertions.assertEquals(lineage, GsonUtils.GSON.fromJson(json, Partition.class).getRestoreLineage());

                RestoreJob readJob = writeAndRead(job);
                Assertions.assertEquals(stats.toString(), readJob.getReuseShadowStats().toString());
            }
        } finally {
            Config.enable_table_meta_streaming_json = oldTableMetaStreaming;
            Config.enable_backup_restore_job_streaming_json = oldJobStreaming;
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Writing the lineage
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testBuildRestoreLineage() {
        BackupOlapTableInfo tblInfo = jobInfo.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        BackupPartitionInfo partInfo = tblInfo.getPartInfo(CatalogMocker.TEST_PARTITION1_NAME);
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION),
                RestoreJob.buildRestoreLineage(jobInfo, tblInfo, partInfo, RESTORE_TIME));

        // The commit seq of the table is missing.
        jobInfo.tableCommitSeqMap.clear();
        Assertions.assertEquals(RestoreLineage.UNKNOWN_COMMIT_SEQ,
                RestoreJob.buildRestoreLineage(jobInfo, tblInfo, partInfo, RESTORE_TIME).getSrcCommitSeq());
        // A backup of an old version has no commit seq map.
        jobInfo.tableCommitSeqMap = null;
        Assertions.assertEquals(RestoreLineage.UNKNOWN_COMMIT_SEQ,
                RestoreJob.buildRestoreLineage(jobInfo, tblInfo, partInfo, RESTORE_TIME).getSrcCommitSeq());
    }

    @Test
    public void testStampRewritesInheritedLineage() {
        // p1 carries the lineage of another restore (e.g. the upstream's own lineage), p2 has none.
        RestoreLineage stale = STALE;
        p1().setRestoreLineage(stale);
        // test_tbl is not restored by this job, its lineage must be kept.
        Partition untouched = ((OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID))
                .getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        untouched.setRestoreLineage(stale);

        job.stampRestoreLineage(db, RESTORE_TIME);

        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION), p1().getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION), p2().getRestoreLineage());
        Assertions.assertEquals(stale, untouched.getRestoreLineage());
    }

    @Test
    public void testClearLineageInBackupMeta() {
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable remoteTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        RestoreJob restoreJob = newJob(jobInfo, backupMeta, false);

        restoreJob.clearRestoreLineageInBackupMeta();

        for (Partition part : remoteTbl.getPartitions()) {
            Assertions.assertNull(part.getRestoreLineage());
        }
    }

    @Test
    public void testClearVersionResetCommitSeqInBackupMeta() {
        // The backup meta is a deep copy of the source table, which carries the boundary of its own version
        // resets: the journal ids of the source cluster mean nothing to the restored partitions.
        for (Partition part : tbl2.getPartitions()) {
            part.setVersionResetCommitSeq(123456L);
            part.setRestoreEpoch(654321L);
        }
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable remoteTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        for (Partition part : remoteTbl.getPartitions()) {
            Assertions.assertEquals(Long.valueOf(123456L), part.getVersionResetCommitSeq());
            Assertions.assertEquals(Long.valueOf(654321L), part.getRestoreEpoch());
        }
        RestoreJob restoreJob = newJob(jobInfo, backupMeta, false);

        restoreJob.clearRestoreLineageInBackupMeta();

        for (Partition part : remoteTbl.getPartitions()) {
            Assertions.assertNull(part.getVersionResetCommitSeq());
            Assertions.assertNull(part.getRestoreEpoch());
        }
    }

    @Test
    public void testVersionResetCommitSeqOnCommitAndReplay() throws Exception {
        // p1 and p2 exist locally and are overwritten (non-atomic restore): the restore job writes back their
        // versions. The binlogs written before carry the versions of the sequence before it, see
        // Partition#getVersionResetCommitSeq, the boundary and restore epoch are set for them.
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);
        // test_tbl is not restored by this job
        Partition untouched = ((OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID))
                .getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        Assertions.assertNull(p1().getVersionResetCommitSeq());
        Assertions.assertNull(p1().getRestoreEpoch());
        Mockito.when(env.getLastKnownJournalId()).thenReturn(777L);

        Status st = job.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(SRC_P1_VERSION, p1().getVisibleVersion());
        Assertions.assertEquals(Long.valueOf(777L), p1().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(777L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
        Assertions.assertNull(untouched.getVersionResetCommitSeq());
        Assertions.assertNull(untouched.getRestoreEpoch());
        Mockito.verify(env, Mockito.never()).getReplayedJournalId();
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();

        // The follower replays the FINISHED job written above, with the journal it replayed last. The edit log
        // is not read.
        RestoreJob replayed = writeAndRead(job);
        replayed.setEnv(env);
        p1().setVersionResetCommitSeq(null);
        p1().setRestoreEpoch(null);
        p2().setVersionResetCommitSeq(5L);
        p2().setRestoreEpoch(1L);
        Mockito.clearInvocations(editLog);
        Mockito.when(env.getReplayedJournalId()).thenReturn(800L);
        replayed.replayRun();
        Assertions.assertEquals(Long.valueOf(800L), p1().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(800L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
        Assertions.assertNull(untouched.getVersionResetCommitSeq());
        Assertions.assertNull(untouched.getRestoreEpoch());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();
    }

    @Test
    public void testIncrementalAppendSkipsVersionResetBoundaryAndEpochOnCommitAndReplay() throws Exception {
        // Non-atomic incremental append keeps the existing tablet and appends (5, 8] on top of it:
        // p1 is incrementally appended and must keep its existing vrcs/restoreEpoch (null or earlier value),
        // while p2 is overwritten as a whole and gets the new vrcs/restoreEpoch.
        RestoreReuseResult reuseResult = new RestoreReuseResult();
        RestoreReuseResult.Decision incDecision = new RestoreReuseResult.Decision();
        incDecision.tableId = tbl2.getId();
        incDecision.partitionId = p1().getId();
        incDecision.tableName = tbl2.getName();
        incDecision.partitionName = p1().getName();
        incDecision.version = 5L;
        incDecision.targetVersion = 8L;
        incDecision.incremental = true;
        incDecision.atomic = false;
        incDecision.reason = RestoreReuseResult.INCREMENTAL_VERIFIED;
        reuseResult.addDecision(incDecision);

        RestoreReuseResult.Decision overwriteDecision = new RestoreReuseResult.Decision();
        overwriteDecision.tableId = tbl2.getId();
        overwriteDecision.partitionId = p2().getId();
        overwriteDecision.tableName = tbl2.getName();
        overwriteDecision.partitionName = p2().getName();
        overwriteDecision.version = SRC_P2_VERSION;
        overwriteDecision.incremental = false;
        overwriteDecision.atomic = false;
        overwriteDecision.reason = RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH;
        reuseResult.addDecision(overwriteDecision);

        Deencapsulation.setField(job, "reuseResult", reuseResult);
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), 8L);
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);

        // Case 1: p1 had no earlier boundary/epoch; after incremental append to v8 with no further writes,
        // old binlog v5 must still be recycled by BinlogGcer.
        p1().updateVisibleVersion(5L);
        p1().setVersionResetCommitSeq(null);
        p1().setRestoreEpoch(null);
        Mockito.when(env.getLastKnownJournalId()).thenReturn(900L);

        Status st = job.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(8L, p1().getVisibleVersion());
        Assertions.assertNull(p1().getVersionResetCommitSeq());
        Assertions.assertNull(p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(900L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
        Mockito.verify(editLog, Mockito.never()).getMaxJournalId();

        // Verify old binlog v5 (commitSeq 100) of p1 is still sent to BE when it expires with no new writes.
        TBinlog oldUpsert = BinlogTestUtils.newUpsertBinlog(db.getId(), tbl2.getId(), 100L, 100L, p1().getId(), 5L);
        TableBinlog tableBinlog = new TableBinlog(
                BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap()), oldUpsert, db.getId(), tbl2.getId());
        tableBinlog.addBinlog(new TBinlog(oldUpsert));
        BinlogTombstone tombstone = tableBinlog.commitSeqGc(100L);
        Assertions.assertNotNull(tombstone);
        Map<Long, BinlogGcTask> gcTasks = Maps.newHashMap();
        Deencapsulation.invoke(new BinlogGcer(), "sendTableGcInfoToBe",
                gcTasks, tbl2, tombstone.getTableVersionMap().get(tbl2.getId()),
                tombstone.getPartitionCommitSeqMap());
        Assertions.assertFalse(gcTasks.isEmpty());
        for (BinlogGcTask task : gcTasks.values()) {
            List<TTabletGcBinlogInfo> infos = task.toThrift().getTabletGcBinlogInfos();
            Assertions.assertFalse(infos.isEmpty());
            for (TTabletGcBinlogInfo info : infos) {
                Assertions.assertEquals(5L, info.getVersion());
                Assertions.assertTrue(info.isSetRestoreEpoch());
                Assertions.assertEquals(0L, info.getRestoreEpoch());
            }
        }

        // Case 2: replay path with an earlier boundary/epoch on p1 must preserve them rather than overwriting.
        RestoreJob replayed = writeAndRead(job);
        replayed.setEnv(env);
        p1().setVersionResetCommitSeq(120L);
        p1().setRestoreEpoch(55L);
        p2().setVersionResetCommitSeq(null);
        p2().setRestoreEpoch(null);
        Mockito.when(env.getReplayedJournalId()).thenReturn(950L);
        replayed.replayRun();
        Assertions.assertEquals(Long.valueOf(120L), p1().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(55L), p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(950L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
    }

    @Test
    public void testDirMoveTaskRestoreEpochInThrift() {
        DirMoveTask overwriteTask = new DirMoveTask(null, 1L, 10L, 5000L, db.getId(), tbl2.getId(),
                p1().getId(), 1L, 100L, "/path", 123, true);
        overwriteTask.setRestoreEpoch(5000L);
        TMoveDirReq overwriteReq = overwriteTask.toThrift();
        Assertions.assertTrue(overwriteReq.isSetRestoreEpoch());
        Assertions.assertEquals(5000L, overwriteReq.getRestoreEpoch());

        // Incremental append task does not send restore_epoch even if set.
        DirMoveTask incTask = new DirMoveTask(null, 1L, 11L, 5000L, db.getId(), tbl2.getId(),
                p1().getId(), 1L, 100L, "/path", 123, true);
        incTask.setIncrementalRange(5L, 8L);
        TMoveDirReq incReq = incTask.toThrift();
        Assertions.assertFalse(incReq.isSetRestoreEpoch());

        // Atomic or newly-created partition task without restoreEpoch omits the field.
        DirMoveTask plainTask = new DirMoveTask(null, 1L, 12L, 5000L, db.getId(), tbl2.getId(),
                p1().getId(), 1L, 100L, "/path", 123, true);
        Assertions.assertFalse(plainTask.toThrift().isSetRestoreEpoch());
    }

    private void replayCancellation(RestoreJob commit, RestoreJob cancelled) throws Exception {
        BackupHandler handler = new BackupHandler(env);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), commit);
        handler.replayAddJob(writeAndRead(cancelled));
        AbstractJob current = Deencapsulation.invoke(handler, "getCurrentJob", db.getId());
        Assertions.assertTrue(current.isCancelled());
    }

    private RestoreJob finishDownload(RestoreJob restoreJob) throws Exception {
        Deencapsulation.setField(restoreJob, "state", RestoreJobState.DOWNLOADING);
        Deencapsulation.invoke(restoreJob, "waitingAllDownloadFinished");
        Assertions.assertEquals(RestoreJobState.COMMIT, restoreJob.getState());
        return writeAndRead(restoreJob);
    }

    @Test
    public void testReplayLateRestoreCancellationPreservesNewBackup() throws Exception {
        job.jobId = 5000L;
        BackupHandler handler = new BackupHandler(env);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), finishDownload(job));
        Assertions.assertTrue(job.cancel().ok());

        BackupJob backup = new BackupJob("new_backup", db.getId(), db.getFullName(), Lists.newArrayList(),
                100000L, BackupContent.ALL, env, Repository.KEEP_ON_LOCAL_REPO_ID, 0L);
        handler.replayAddJob(backup);
        handler.replayAddJob(writeAndRead(job));
        Assertions.assertSame(backup, handler.getJob(db.getId()));
        Assertions.assertTrue(backup.isPending());
    }

    @Test
    public void testReplayLateCancellationPreservesNewRestore() throws Exception {
        job.jobId = 5000L;
        finishDownload(job);
        Assertions.assertTrue(job.cancel().ok());

        BackupHandler handler = new BackupHandler(env);
        RestoreJob next = newJob(jobInfo, null, false);
        next.createTime = job.getCreateTime() + 1;
        handler.replayAddJob(next);
        handler.replayAddJob(writeAndRead(job));
        Assertions.assertSame(next, handler.getJob(db.getId()));
        Assertions.assertTrue(next.isPending());
    }

    @Test
    public void testReplayCancelAfterIdAssignedOnLeader() throws Exception {
        RestoreJob pending = writeAndRead(job);
        job.jobId = 5000L;
        Assertions.assertTrue(job.cancel().ok());
        replayCancellation(pending, job);
    }

    @Test
    public void testCancelBeforeFirstMoveKeepsColdPartitionGcAndReplayMatches() throws Exception {
        com.google.common.collect.Table<Long, Long, Long> versions =
                Deencapsulation.getField(job, "restoredVersionInfo");
        versions.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);
        p2().updateVisibleVersion(25L);
        p2().setVersionResetCommitSeq(100L);
        p2().setRestoreEpoch(50L);
        Mockito.when(env.getLastKnownJournalId()).thenReturn(900L);
        Mockito.when(env.getReplayedJournalId()).thenReturn(920L);
        RestoreJob commit = finishDownload(job);
        Assertions.assertTrue(job.cancel().ok());
        Assertions.assertEquals(100L, p2().getVersionResetCommitSeq());
        Assertions.assertEquals(50L, p2().getRestoreEpoch());
        replayCancellation(commit, job);
        Assertions.assertEquals(100L, p2().getVersionResetCommitSeq());
        Assertions.assertEquals(50L, p2().getRestoreEpoch());

        TBinlog upsert = BinlogTestUtils.newUpsertBinlog(db.getId(), tbl2.getId(), 800L, 800L, p2().getId(), 25L);
        TableBinlog tb = new TableBinlog(
                BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap()), upsert, db.getId(), tbl2.getId());
        tb.addBinlog(new TBinlog(upsert));
        BinlogTombstone tombstone = tb.commitSeqGc(800L);
        Map<Long, BinlogGcTask> tasks = Maps.newHashMap();
        Deencapsulation.invoke(new BinlogGcer(), "sendTableGcInfoToBe",
                tasks, tbl2, tombstone.getTableVersionMap().get(tbl2.getId()), tombstone.getPartitionCommitSeqMap());
        Assertions.assertEquals(3, tasks.size());
    }

    @Test
    public void testCancelAfterFailoverFromCommitAssumesMoveMayHaveRun() throws Exception {
        com.google.common.collect.Table<Long, Long, Long> versions =
                Deencapsulation.getField(job, "restoredVersionInfo");
        versions.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);
        Deencapsulation.setField(job, "jobId", 5000L);
        com.google.common.collect.Table<Long, Long, SnapshotInfo> snapshots =
                Deencapsulation.getField(job, "snapshotInfos");
        snapshots.put(10002L, 9002L, new SnapshotInfo(db.getId(), tbl2.getId(), p2().getId(),
                1L, 10002L, 9002L, 123, "/path", Lists.newArrayList()));
        RestoreJob promoted = finishDownload(job);
        RestoreJob follower = writeAndRead(promoted);
        // The old master submitted MOVE after logging COMMIT. Neither subscriber saw COMMITTING.
        try (MockedStatic<AgentTaskExecutor> executor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            executor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class))).thenReturn(true);
            job.commit();
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            executor.verify(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)));
            Assertions.assertFalse((boolean) Deencapsulation.getField(job, "beforeFirstMove"));
        }
        promoted.setEnv(env);
        Mockito.when(env.getLastKnownJournalId()).thenReturn(900L);
        Assertions.assertTrue(promoted.cancel().ok());
        Assertions.assertEquals(900L, p2().getVersionResetCommitSeq());
        Assertions.assertEquals(job.getJobId(), p2().getRestoreEpoch());
        p2().setVersionResetCommitSeq(100L);
        p2().setRestoreEpoch(50L);
        Mockito.when(env.getReplayedJournalId()).thenReturn(920L);
        replayCancellation(follower, promoted);
        Assertions.assertEquals(920L, p2().getVersionResetCommitSeq());
        Assertions.assertEquals(job.getJobId(), p2().getRestoreEpoch());
    }

    @Test
    public void testCancelInCommittingAdvancesBoundaryAndRestoreEpochAndReplayMatches() throws Exception {
        // p1 is incrementally appended (no restore_epoch sent on MOVE), p2 is non-atomic overwritten
        // (MOVE carries restore_epoch = jobId). When cancelled in COMMITTING, p2 must advance BOTH vrcs
        // and restoreEpoch = jobId so:
        // 1. Pre-restore UPSERTs (commitSeq <= vrcs) are skipped by BinlogGcer (never sent with new epoch).
        // 2. Post-cancel UPSERTs (commitSeq > vrcs) carry restoreEpoch = jobId so already-moved replicas
        //    do not permanently skip GC.
        // 3. p1 (incremental) is untouched.
        RestoreReuseResult reuseResult = new RestoreReuseResult();
        RestoreReuseResult.Decision incDecision = new RestoreReuseResult.Decision();
        incDecision.tableId = tbl2.getId();
        incDecision.partitionId = p1().getId();
        incDecision.tableName = tbl2.getName();
        incDecision.partitionName = p1().getName();
        incDecision.version = 5L;
        incDecision.targetVersion = 8L;
        incDecision.incremental = true;
        incDecision.atomic = false;
        incDecision.reason = RestoreReuseResult.INCREMENTAL_VERIFIED;
        reuseResult.addDecision(incDecision);
        Deencapsulation.setField(job, "reuseResult", reuseResult);

        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), 8L);
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);

        p1().setVersionResetCommitSeq(null);
        p1().setRestoreEpoch(null);
        p2().setVersionResetCommitSeq(100L);
        p2().setRestoreEpoch(50L);
        p2().updateVisibleVersion(25L);

        // Master cancels in COMMITTING.
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Mockito.when(env.getLastKnownJournalId()).thenReturn(900L);
        Status cancelSt = job.cancel();
        Assertions.assertTrue(cancelSt.ok(), cancelSt.toString());
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertNull(p1().getVersionResetCommitSeq());
        Assertions.assertNull(p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(900L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());

        // Verify BinlogGcer skips pre-restore UPSERT (commitSeq=800 <= 900) and sends post-cancel UPSERT
        // (commitSeq=950 > 900) with restore_epoch = jobId.
        TBinlog preUpsert = BinlogTestUtils.newUpsertBinlog(db.getId(), tbl2.getId(), 800L, 800L, p2().getId(), 10L);
        TBinlog postUpsert = BinlogTestUtils.newUpsertBinlog(db.getId(), tbl2.getId(), 950L, 950L, p2().getId(), 25L);
        TableBinlog tb = new TableBinlog(
                BinlogTestUtils.newMockBinlogConfigCache(Maps.newHashMap()), preUpsert, db.getId(), tbl2.getId());
        tb.addBinlog(new TBinlog(preUpsert));
        tb.addBinlog(new TBinlog(postUpsert));

        // Round 1: expire pre-restore UPSERT -> skipped by vrcs=900.
        BinlogTombstone preTombstone = tb.commitSeqGc(800L);
        Map<Long, BinlogGcTask> preTasks = Maps.newHashMap();
        Deencapsulation.invoke(new BinlogGcer(), "sendTableGcInfoToBe",
                preTasks, tbl2, preTombstone.getTableVersionMap().get(tbl2.getId()),
                preTombstone.getPartitionCommitSeqMap());
        Assertions.assertTrue(preTasks.isEmpty());

        // Round 2: expire post-cancel UPSERT -> sent with restore_epoch = jobId.
        BinlogTombstone postTombstone = tb.commitSeqGc(950L);
        Map<Long, BinlogGcTask> postTasks = Maps.newHashMap();
        Deencapsulation.invoke(new BinlogGcer(), "sendTableGcInfoToBe",
                postTasks, tbl2, postTombstone.getTableVersionMap().get(tbl2.getId()),
                postTombstone.getPartitionCommitSeqMap());
        Assertions.assertFalse(postTasks.isEmpty());
        for (BinlogGcTask task : postTasks.values()) {
            for (TTabletGcBinlogInfo info : task.toThrift().getTabletGcBinlogInfos()) {
                Assertions.assertEquals(25L, info.getVersion());
                Assertions.assertEquals(job.getJobId(), info.getRestoreEpoch());
            }
        }

        // Follower replayCancel from COMMIT state (since COMMITTING is not logged).
        RestoreJob followerJob = newJob(jobInfo, null, false);
        Deencapsulation.setField(followerJob, "jobId", job.getJobId());
        Deencapsulation.setField(followerJob, "state", RestoreJobState.COMMIT);
        Deencapsulation.setField(followerJob, "reuseResult", reuseResult);
        com.google.common.collect.Table<Long, Long, Long> followerRvi =
                Deencapsulation.getField(followerJob, "restoredVersionInfo");
        followerRvi.put(tbl2.getId(), p1().getId(), 8L);
        followerRvi.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);

        p1().setVersionResetCommitSeq(null);
        p1().setRestoreEpoch(null);
        p2().setVersionResetCommitSeq(100L);
        p2().setRestoreEpoch(50L);
        Mockito.when(env.getReplayedJournalId()).thenReturn(920L);
        followerJob.replayCancel();
        Assertions.assertNull(p1().getVersionResetCommitSeq());
        Assertions.assertNull(p1().getRestoreEpoch());
        Assertions.assertEquals(Long.valueOf(920L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
    }

    @Test
    public void testAllTabletCommittedFailureCancelsAndAdvancesBoundary() throws Exception {
        // When allTabletCommitted(false) fails (e.g. a kept partition was written), run() cancels the job
        // while state is COMMITTING and advances both vrcs and restoreEpoch for overwritten partitions.
        RestoreReuseResult reuseResult = new RestoreReuseResult();
        RestoreReuseResult.Decision keptDecision = new RestoreReuseResult.Decision();
        keptDecision.tableId = tbl2.getId();
        keptDecision.partitionId = p1().getId();
        keptDecision.tableName = tbl2.getName();
        keptDecision.partitionName = p1().getName();
        keptDecision.version = 5L;
        keptDecision.kept = true;
        keptDecision.atomic = false;
        keptDecision.reason = RestoreReuseResult.KEPT_DIGEST_VERIFIED;
        reuseResult.addDecision(keptDecision);
        Deencapsulation.setField(job, "reuseResult", reuseResult);

        // Simulate p1 changed version during COMMITTING so checkKeptPartitions fails inside allTabletCommitted.
        p1().updateVisibleVersion(99L);
        p2().setVersionResetCommitSeq(null);
        p2().setRestoreEpoch(null);

        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Deencapsulation.setField(job, "repo", Mockito.mock(Repository.class));
        Mockito.when(env.getLastKnownJournalId()).thenReturn(1100L);

        job.run();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertEquals(Long.valueOf(1100L), p2().getVersionResetCommitSeq());
        Assertions.assertEquals(Long.valueOf(job.getJobId()), p2().getRestoreEpoch());
    }

    @Test
    public void testCancelBeforeCommitDoesNotModifyBoundaryOrRestoreEpoch() {
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);

        for (RestoreJobState earlyState : new RestoreJobState[] {
                RestoreJobState.PENDING, RestoreJobState.SNAPSHOTING,
                RestoreJobState.DOWNLOAD, RestoreJobState.DOWNLOADING}) {
            RestoreJob earlyJob = newJob(jobInfo, null, false);
            com.google.common.collect.Table<Long, Long, Long> rvi =
                    Deencapsulation.getField(earlyJob, "restoredVersionInfo");
            rvi.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            Deencapsulation.setField(earlyJob, "state", earlyState);

            p1().setVersionResetCommitSeq(100L);
            p1().setRestoreEpoch(50L);

            Status st = earlyJob.cancel();
            Assertions.assertTrue(st.ok(), st.toString());
            Assertions.assertEquals(Long.valueOf(100L), p1().getVersionResetCommitSeq(), earlyState.name());
            Assertions.assertEquals(Long.valueOf(50L), p1().getRestoreEpoch(), earlyState.name());
        }
    }

    @Test
    public void testMixedVersionBeCapabilityBlocksNonAtomicBinlogOverwriteCommit() {
        boolean oldBinlog = Config.enable_feature_binlog;
        boolean oldRequireCap = Config.restore_reuse_require_capability;
        BinlogConfig oldTblBinlog = tbl2.getBinlogConfig();
        try {
            Config.enable_feature_binlog = true;
            Config.restore_reuse_require_capability = true;

            long beId = 9001L;
            Backend be = new Backend(beId, "127.0.0.1", 9050);
            be.setAlive(true);
            be.setRestoreReuseCapability(3); // older BE without restore_epoch support
            SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
            Mockito.when(systemInfo.getBackend(beId)).thenReturn(be);
            mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);

            com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                    Deencapsulation.getField(job, "restoredVersionInfo");
            restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            com.google.common.collect.Table<Long, Long, SnapshotInfo> snapInfos =
                    Deencapsulation.getField(job, "snapshotInfos");
            snapInfos.put(10001L, beId, new SnapshotInfo(db.getId(), tbl2.getId(), p1().getId(),
                    1L, 10001L, beId, 123, "/path", Lists.newArrayList()));

            // 1. Binlog disabled on both db and table -> allowed even on older BE.
            tbl2.setBinlogConfig(new BinlogConfig(false, 86400L, Long.MAX_VALUE, Long.MAX_VALUE));
            Assertions.assertTrue(job.checkBinlogGcRestoreEpochCapability().ok());

            // 2. Table binlog enabled + older BE (cap 3 < 4) -> blocked before moving any tablet.
            tbl2.setBinlogConfig(new BinlogConfig(true, 86400L, Long.MAX_VALUE, Long.MAX_VALUE));
            Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
            job.commit();
            Assertions.assertFalse(job.getStatus().ok());
            Assertions.assertTrue(job.getStatus().getErrMsg().contains("restore_epoch"));
            Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());

            // 3. Upgrade BE to capability 4 -> allowed.
            be.setRestoreReuseCapability(RestoreJob.RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH);
            Assertions.assertTrue(job.checkBinlogGcRestoreEpochCapability().ok());
        } finally {
            tbl2.setBinlogConfig(oldTblBinlog);
            Config.enable_feature_binlog = oldBinlog;
            Config.restore_reuse_require_capability = oldRequireCap;
        }
    }

    @Test
    public void testCommitDefersBeforeFirstHeartbeatAfterFailoverThenProceedsOrFails() throws Exception {
        boolean oldBinlog = Config.enable_feature_binlog;
        boolean oldRequireCap = Config.restore_reuse_require_capability;
        BinlogConfig oldTblBinlog = tbl2.getBinlogConfig();
        try (MockedStatic<AgentTaskExecutor> mockedExecutor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            List<AgentTask> submittedTasks = Lists.newArrayList();
            mockedExecutor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)))
                    .thenAnswer(inv -> {
                        AgentBatchTask batch = inv.getArgument(0);
                        submittedTasks.addAll(batch.getAllTasks());
                        return true;
                    });
            Config.enable_feature_binlog = true;
            Config.restore_reuse_require_capability = true;
            tbl2.setBinlogConfig(new BinlogConfig(true, 86400L, Long.MAX_VALUE, Long.MAX_VALUE));

            long beId = 9002L;
            Backend be = new Backend(beId, "127.0.0.1", 9050);
            be.setAlive(true);
            // Simulate FE failover/restart before the first heartbeat returns: capability=0, reported=false.
            Assertions.assertFalse(be.hasReportedRestoreReuseCapability());
            SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
            Mockito.when(systemInfo.getBackend(beId)).thenReturn(be);
            mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);

            p1().setVersionResetCommitSeq(null);
            p1().setRestoreEpoch(null);

            com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                    Deencapsulation.getField(job, "restoredVersionInfo");
            restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            com.google.common.collect.Table<Long, Long, SnapshotInfo> snapInfos =
                    Deencapsulation.getField(job, "snapshotInfos");
            snapInfos.put(10002L, beId, new SnapshotInfo(db.getId(), tbl2.getId(), p1().getId(),
                    1L, 10002L, beId, 123, "/path", Lists.newArrayList()));
            Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
            Deencapsulation.setField(job, "repo", Mockito.mock(Repository.class));

            // 1. Before first heartbeat: run() defers in COMMIT without cancelling or advancing vrcs/restoreEpoch.
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());
            Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
            Assertions.assertNull(p1().getVersionResetCommitSeq());
            Assertions.assertNull(p1().getRestoreEpoch());
            Assertions.assertTrue(submittedTasks.isEmpty());

            // 2. First heartbeat arrives reporting capability=4 -> next run() sends DirMoveTask and enters COMMITTING.
            be.handleHbResponse(new BackendHbResponse(beId, 9060, 8040, 8060, System.currentTimeMillis(), 1L,
                    "new", "mix", 0, 0, false, -1, 0)
                    .setRestoreReuseCapability(RestoreJob.RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH), false);
            Assertions.assertTrue(be.hasReportedRestoreReuseCapability());
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
            long moveTasksAfterCap4 = submittedTasks.stream()
                    .filter(t -> t.getTaskType() == TTaskType.MOVE).count();
            Assertions.assertEquals(1L, moveTasksAfterCap4);

            // 3. Another job where first heartbeat reports capability=3 -> fails and cancels without moving tablets.
            submittedTasks.clear();
            RestoreJob oldBeJob = newJob(jobInfo, null, false);
            com.google.common.collect.Table<Long, Long, Long> rvi2 =
                    Deencapsulation.getField(oldBeJob, "restoredVersionInfo");
            rvi2.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            com.google.common.collect.Table<Long, Long, SnapshotInfo> snapInfos2 =
                    Deencapsulation.getField(oldBeJob, "snapshotInfos");
            snapInfos2.put(10002L, beId, new SnapshotInfo(db.getId(), tbl2.getId(), p1().getId(),
                    1L, 10002L, beId, 123, "/path", Lists.newArrayList()));
            RestoreJob commit = finishDownload(oldBeJob);
            Deencapsulation.setField(oldBeJob, "repo", Mockito.mock(Repository.class));

            be.handleHbResponse(new BackendHbResponse(beId, 9060, 8040, 8060, System.currentTimeMillis(), 1L,
                    "old", "mix", 0, 0, false, -1, 0).setRestoreReuseCapability(3), false);
            oldBeJob.run();
            Assertions.assertEquals(RestoreJobState.CANCELLED, oldBeJob.getState());
            Assertions.assertFalse(oldBeJob.getStatus().ok());
            Assertions.assertTrue(oldBeJob.getStatus().getErrMsg().contains("restore_epoch"));
            Assertions.assertNull(p1().getVersionResetCommitSeq());
            Assertions.assertNull(p1().getRestoreEpoch());
            replayCancellation(commit, oldBeJob);
            Assertions.assertNull(p1().getVersionResetCommitSeq());
            Assertions.assertNull(p1().getRestoreEpoch());
            Assertions.assertTrue(submittedTasks.stream().noneMatch(t -> t.getTaskType() == TTaskType.MOVE));
        } finally {
            tbl2.setBinlogConfig(oldTblBinlog);
            Config.enable_feature_binlog = oldBinlog;
            Config.restore_reuse_require_capability = oldRequireCap;
        }
    }

    @Test
    public void testFastFailBeforeDownloadOnOldBeAndAllowIncrementalOrUnreportedBe() {
        boolean oldBinlog = Config.enable_feature_binlog;
        boolean oldRequireCap = Config.restore_reuse_require_capability;
        BinlogConfig oldTblBinlog = tbl2.getBinlogConfig();
        try (MockedStatic<AgentTaskExecutor> mockedExecutor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            List<AgentTask> submittedTasks = Lists.newArrayList();
            mockedExecutor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)))
                    .thenAnswer(inv -> {
                        AgentBatchTask batch = inv.getArgument(0);
                        submittedTasks.addAll(batch.getAllTasks());
                        return true;
                    });
            Config.enable_feature_binlog = true;
            Config.restore_reuse_require_capability = true;
            tbl2.setBinlogConfig(new BinlogConfig(true, 86400L, Long.MAX_VALUE, Long.MAX_VALUE));

            long beId = 9003L;
            Backend be = new Backend(beId, "127.0.0.1", 9050);
            be.setAlive(true);
            be.setRestoreReuseCapability(3); // confirmed older BE
            SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
            Mockito.when(systemInfo.getBackend(beId)).thenReturn(be);
            mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);

            // 1. Known online old BE on non-incremental overwritten partition: fast-fails in DOWNLOAD before
            //    sending any download task and does NOT advance vrcs / restoreEpoch.
            p1().setVersionResetCommitSeq(100L);
            p1().setRestoreEpoch(50L);
            com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                    Deencapsulation.getField(job, "restoredVersionInfo");
            restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            com.google.common.collect.Table<Long, Long, SnapshotInfo> snapInfos =
                    Deencapsulation.getField(job, "snapshotInfos");
            snapInfos.put(10003L, beId, new SnapshotInfo(db.getId(), tbl2.getId(), p1().getId(),
                    1L, 10003L, beId, 123, "/path", Lists.newArrayList()));
            Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOAD);
            Deencapsulation.setField(job, "repo", Mockito.mock(Repository.class));

            job.run();
            Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
            Assertions.assertFalse(job.getStatus().ok());
            Assertions.assertTrue(job.getStatus().getErrMsg().contains("restore_epoch"));
            Assertions.assertEquals(Long.valueOf(100L), p1().getVersionResetCommitSeq());
            Assertions.assertEquals(Long.valueOf(50L), p1().getRestoreEpoch());
            Assertions.assertTrue(submittedTasks.stream().noneMatch(t -> t.getTaskType() == TTaskType.DOWNLOAD));

            // 2. Incremental append partition on old BE (cap=3) is NOT falsely blocked.
            RestoreJob incJob = newJob(jobInfo, null, false);
            RestoreReuseResult reuseResult = new RestoreReuseResult();
            RestoreReuseResult.Decision incDecision = new RestoreReuseResult.Decision();
            incDecision.tableId = tbl2.getId();
            incDecision.partitionId = p1().getId();
            incDecision.tableName = tbl2.getName();
            incDecision.partitionName = p1().getName();
            incDecision.version = 5L;
            incDecision.targetVersion = 8L;
            incDecision.incremental = true;
            incDecision.atomic = false;
            incDecision.reason = RestoreReuseResult.INCREMENTAL_VERIFIED;
            reuseResult.addDecision(incDecision);
            Deencapsulation.setField(incJob, "reuseResult", reuseResult);
            com.google.common.collect.Table<Long, Long, Long> incRvi =
                    Deencapsulation.getField(incJob, "restoredVersionInfo");
            incRvi.put(tbl2.getId(), p1().getId(), 8L);
            com.google.common.collect.Table<Long, Long, SnapshotInfo> incSnaps =
                    Deencapsulation.getField(incJob, "snapshotInfos");
            incSnaps.put(10003L, beId, new SnapshotInfo(db.getId(), tbl2.getId(), p1().getId(),
                    1L, 10003L, beId, 123, "/path", Lists.newArrayList()));
            Assertions.assertTrue(incJob.checkBinlogGcRestoreEpochCapability(false, null).ok());

            // 3. Unreported BE (pre-first-heartbeat) does NOT falsely fast-fail before DOWNLOAD.
            be.resetRestoreReuseCapabilityReported();
            Assertions.assertTrue(job.checkBinlogGcRestoreEpochCapability(false, null).ok());
        } finally {
            tbl2.setBinlogConfig(oldTblBinlog);
            Config.enable_feature_binlog = oldBinlog;
            Config.restore_reuse_require_capability = oldRequireCap;
        }
    }

    @Test
    public void testStampExistingPartitionOnCommitAndReplay() throws Exception {
        // Path 1: p1 exists locally and is overwritten (non-atomic restore), the restore job writes back its
        // version. It carries the lineage of an earlier restore.
        p1().setRestoreLineage(STALE);
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);

        Status st = job.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        long restoreTime = job.getFinishedTime();
        Assertions.assertTrue(restoreTime > 0);
        Assertions.assertEquals(SRC_P1_VERSION, p1().getVisibleVersion());
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, restoreTime), p1().getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime), p2().getRestoreLineage());
        Mockito.verify(editLog).logRestoreJob(job);

        // The follower replays the FINISHED job from the edit log written above, and writes the same lineage.
        RestoreJob replayed = writeAndRead(job);
        replayed.setEnv(env);
        p1().setRestoreLineage(STALE);
        p2().setRestoreLineage(null);
        replayed.replayRun();
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, restoreTime), p1().getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime), p2().getRestoreLineage());
    }

    @Test
    public void testStampNewPartitionOnCommit() throws Exception {
        // Path 2: p2 does not exist locally, it is created from the backup meta (resetPartitionForRestore).
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable remoteTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        RestoreJob restoreJob = newJob(jobInfo, backupMeta, false);
        // p2 does not exist locally.
        Partition localP2 = p2();
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        idToPartition.remove(localP2.getId());
        nameToPartition.remove(localP2.getName());
        Assertions.assertNull(p2());
        SystemInfoService systemInfoService = Mockito.mock(SystemInfoService.class);
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfoService);
        Map<Tag, List<Long>> beIds = Maps.newHashMap();
        beIds.put(Tag.DEFAULT_BACKEND_TAG, Lists.newArrayList(CatalogMocker.BACKEND1_ID,
                CatalogMocker.BACKEND2_ID, CatalogMocker.BACKEND3_ID));
        Mockito.when(systemInfoService.selectBackendIdsForReplicaCreation(Mockito.any(), Mockito.any(),
                Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean()))
                .thenReturn(Pair.of(beIds, TStorageMedium.HDD));

        restoreJob.clearRestoreLineageInBackupMeta();
        Partition restorePart = restoreJob.resetPartitionForRestore(tbl2, remoteTbl,
                CatalogMocker.TEST_PARTITION2_NAME, new ReplicaAllocation((short) 3));
        Assertions.assertNull(restorePart.getRestoreLineage());
        tbl2.addPartition(restorePart);

        Status st = restoreJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertSame(restorePart, p2());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreJob.getFinishedTime()),
                p2().getRestoreLineage());
    }

    @Test
    public void testStampNewTableOnCommit() throws Exception {
        // Path 3: the table does not exist locally, it is created from the backup meta (resetIdsForRestore).
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable remoteTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        RestoreJob restoreJob = newJob(jobInfo, backupMeta, false);
        restoreJob.clearRestoreLineageInBackupMeta();
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        remoteTbl.setId(tbl2.getId() + 100);
        db.registerTable(remoteTbl);

        Status st = restoreJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable restored = currentTbl2();
        Assertions.assertSame(remoteTbl, restored);
        long restoreTime = restoreJob.getFinishedTime();
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, restoreTime),
                restored.getPartition(CatalogMocker.TEST_PARTITION1_NAME).getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime),
                restored.getPartition(CatalogMocker.TEST_PARTITION2_NAME).getRestoreLineage());
    }

    @Test
    public void testStampAtomicRestoreOnCommit() throws Exception {
        // Path 4: atomic restore, the table is created from the backup meta under a temp name, and replaces
        // the local table at commit.
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable remoteTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        RestoreJob restoreJob = newJob(jobInfo, backupMeta, true);
        restoreJob.clearRestoreLineageInBackupMeta();
        p1().setRestoreLineage(STALE);
        remoteTbl.setId(tbl2.getId() + 100);
        remoteTbl.setName(RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL2_NAME));
        db.registerTable(remoteTbl);

        Status st = restoreJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable restored = currentTbl2();
        Assertions.assertSame(remoteTbl, restored);
        long restoreTime = restoreJob.getFinishedTime();
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, restoreTime),
                restored.getPartition(CatalogMocker.TEST_PARTITION1_NAME).getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime),
                restored.getPartition(CatalogMocker.TEST_PARTITION2_NAME).getRestoreLineage());
    }

    // ---------------------------------------------------------------------------------------------
    // Shadow statistics
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testCheckL0() {
        Partition part = p1();
        part.updateVersionForRestore(SRC_P1_VERSION);

        Assertions.assertEquals(L0Verdict.NO_LOCAL_PARTITION, RestoreReuseShadowStats.checkL0(null,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
        Assertions.assertEquals(L0Verdict.NO_LINEAGE, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));

        part.setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        // 1. same source partition.
        Assertions.assertEquals(L0Verdict.REUSABLE, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
        Assertions.assertEquals(L0Verdict.LINEAGE_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID + 1, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
        Assertions.assertEquals(L0Verdict.LINEAGE_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID + 1, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
        Assertions.assertEquals(L0Verdict.LINEAGE_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P2_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
        // 3. the source partition was written after the last backup.
        Assertions.assertEquals(L0Verdict.SOURCE_VERSION_CHANGED, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION + 1, SRC_COMMIT_SEQ));
        // 4. commit seq.
        Assertions.assertEquals(L0Verdict.REUSABLE, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ + 100));
        Assertions.assertEquals(L0Verdict.COMMIT_SEQ_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ - 1));
        Assertions.assertEquals(L0Verdict.COMMIT_SEQ_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, RestoreLineage.UNKNOWN_COMMIT_SEQ));
        part.setRestoreLineage(new RestoreLineage(SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION,
                RestoreLineage.UNKNOWN_COMMIT_SEQ, BACKUP_TIME, RESTORE_TIME));
        Assertions.assertEquals(L0Verdict.COMMIT_SEQ_MISMATCH, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));

        // 2. the local partition was written after the restore.
        part.setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        part.updateVisibleVersion(SRC_P1_VERSION + 1);
        Assertions.assertEquals(L0Verdict.LOCAL_VERSION_CHANGED, RestoreReuseShadowStats.checkL0(part,
                SRC_DB_ID, SRC_TBL_ID, SRC_P1_ID, SRC_P1_VERSION, SRC_COMMIT_SEQ));
    }

    @Test
    public void testComputeReuseShadowStats() throws Exception {
        // p1 was restored from the same source partition and nothing changed since then.
        p1().updateVersionForRestore(SRC_P1_VERSION);
        p1().setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        long bytes = setReplicaDataSizes(p1());
        Assertions.assertTrue(bytes > 0);
        // p2 was restored from the same source, but has been loaded since then.
        p2().updateVersionForRestore(SRC_P2_VERSION);
        p2().setRestoreLineage(expectedLineage(SRC_P2_ID, SRC_P2_VERSION));
        p2().updateVisibleVersion(SRC_P2_VERSION + 1);
        // A table that does not exist locally.
        BackupOlapTableInfo absentTbl = new BackupOlapTableInfo();
        absentTbl.id = SRC_TBL_ID + 1;
        absentTbl.partitions.put("a1", partInfo(4001, 2));
        absentTbl.partitions.put("a2", partInfo(4002, 2));
        jobInfo.backupOlapTableObjects.put("absent_tbl", absentTbl);

        long p1Version = p1().getVisibleVersion();
        job.computeReuseShadowStats(db);

        RestoreReuseShadowStats stats = job.getReuseShadowStats();
        Assertions.assertNotNull(stats);
        Assertions.assertEquals(4, stats.getPartitions());
        Assertions.assertEquals(1, stats.getReusable());
        Assertions.assertEquals(bytes, stats.getReusableBytesSingleReplica());
        Assertions.assertEquals(1, stats.getLocalVersionChanged());
        Assertions.assertEquals(2, stats.getNoLocalPartition());
        Assertions.assertEquals(0, stats.getNoLineage() + stats.getLineageMismatch()
                + stats.getSourceVersionChanged() + stats.getCommitSeqMismatch()
                + stats.getL0PassedButAtomicRestore() + stats.getL0PassedButAggregateTable()
                + stats.getL0PassedButRemoteStorage());
        // Only observes, never modifies.
        Assertions.assertEquals(p1Version, p1().getVisibleVersion());
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION), p1().getRestoreLineage());

        // Shown in the ReuseEstimate column of SHOW RESTORE (after Timeout), and not in SHOW BRIEF RESTORE.
        List<String> fullInfo = job.getFullInfo();
        Assertions.assertEquals(ShowRestoreStmt.TITLE_NAMES.size(), fullInfo.size());
        Assertions.assertEquals("Timeout", ShowRestoreStmt.TITLE_NAMES.get(REUSE_ESTIMATE_COLUMN - 1));
        String shown = fullInfo.get(REUSE_ESTIMATE_COLUMN);
        Assertions.assertEquals("{\"partitions\":4,\"reusable\":1,\"reusable_bytes_single_replica\":" + bytes
                + ",\"reusable_a\":1,\"reusable_b\":0,\"reusable_c\":0,"
                + "\"l0_passed_but_atomic_restore\":0,\"l0_passed_but_aggregate_table\":0,"
                + "\"l0_passed_but_remote_storage\":0,\"l0_passed_but_hidden_state_mow\":0,"
                + "\"l0_passed_but_hidden_state_mow_sequence\":0,"
                + "\"l0_passed_but_hidden_state_mow_digest_v1\":0,"
                + "\"l0_passed_but_hidden_state_mor\":0,\"l0_passed_but_mixed_versions\":0,"
                + "\"l0_passed_but_too_many_tablets\":0,"
                + "\"cluster_mismatch\":0,\"no_local\":2,\"no_lineage\":0,"
                + "\"lineage_mismatch\":0,"
                + "\"local_version_changed\":1,\"source_version_changed\":0,\"commit_seq_mismatch\":0}", shown);
        Assertions.assertEquals(ShowRestoreStmt.BRIEF_TITLE_NAMES.size(), job.getBriefInfo().size());

        // Persisted with the job, so that it can be shown on followers and after restart.
        RestoreJob readJob = writeAndRead(job);
        Assertions.assertEquals(shown, readJob.getFullInfo().get(REUSE_ESTIMATE_COLUMN));
    }

    @Test
    public void testComputeReuseShadowStatsNeverFailsTheJob() {
        // Not computed yet.
        List<String> fullInfo = job.getFullInfo();
        Assertions.assertEquals(FeConstants.null_string, fullInfo.get(REUSE_ESTIMATE_COLUMN));

        // A broken job info makes the computation fail, the error is swallowed.
        jobInfo.backupOlapTableObjects.put("broken_tbl", null);
        Assertions.assertDoesNotThrow(() -> job.computeReuseShadowStats(db));
        Assertions.assertNull(job.getReuseShadowStats());
        Assertions.assertTrue(job.getStatus().ok());
    }

    // Set different local data sizes to the replicas of each tablet, returns the expected single replica size.
    private static long setReplicaDataSizes(Partition part) {
        long expected = 0;
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                long size = 100;
                for (Replica replica : tablet.getReplicas()) {
                    replica.setDataSize(size);
                    size += 10;
                }
                expected += size - 10;
            }
        }
        return expected;
    }

    @Test
    public void testSingleReplicaLocalDataSize() {
        Partition part = p1();
        long expected = setReplicaDataSizes(part);
        Assertions.assertTrue(expected > 0);
        // The largest NORMAL replica of each tablet, not the sum or the average of all replicas.
        Assertions.assertEquals(expected, RestoreReuseShadowStats.getSingleReplicaLocalDataSize(part));
        Assertions.assertTrue(expected < part.getDataSize(false /* all replicas */));

        // A replica that is not NORMAL is ignored.
        Tablet tablet = part.getBaseIndex().getTablets().get(0);
        Replica largest = tablet.getReplicas().get(tablet.getReplicas().size() - 1);
        largest.setDataSize(1000000);
        largest.setState(ReplicaState.DECOMMISSION);
        Assertions.assertEquals(expected - 10, RestoreReuseShadowStats.getSingleReplicaLocalDataSize(part));
    }

    private void makeBothPartitionsPassL0() {
        p1().updateVersionForRestore(SRC_P1_VERSION);
        p1().setRestoreLineage(expectedLineage(SRC_P1_ID, SRC_P1_VERSION));
        p2().updateVersionForRestore(SRC_P2_VERSION);
        p2().setRestoreLineage(expectedLineage(SRC_P2_ID, SRC_P2_VERSION));
    }

    @Test
    public void testShadowStatsExcludeUnsupportedCases() {
        makeBothPartitionsPassL0();
        setReplicaDataSizes(p1());
        long p2Bytes = setReplicaDataSizes(p2());

        // Atomic restore.
        RestoreJob atomicJob = newJob(jobInfo, null, true);
        atomicJob.computeReuseShadowStats(db);
        RestoreReuseShadowStats stats = atomicJob.getReuseShadowStats();
        Assertions.assertEquals(2, stats.getPartitions());
        Assertions.assertEquals(2, stats.getL0PassedButAtomicRestore());
        Assertions.assertEquals(0, stats.getReusable());
        Assertions.assertEquals(0, stats.getReusableBytesSingleReplica());

        // Aggregate table.
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        job.computeReuseShadowStats(db);
        stats = job.getReuseShadowStats();
        Assertions.assertEquals(2, stats.getL0PassedButAggregateTable());
        Assertions.assertEquals(0, stats.getReusable());
        Assertions.assertEquals(0, stats.getReusableBytesSingleReplica());

        // Part of p1 is cooled down to remote storage.
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        Replica replica = tablet.getReplicas().get(0);
        tablet.setCooldownConf(replica.getId(), 1);
        replica.setRemoteDataSize(100);
        Assertions.assertTrue(p1().getRemoteDataSize() > 0);
        job.computeReuseShadowStats(db);
        stats = job.getReuseShadowStats();
        Assertions.assertEquals(1, stats.getL0PassedButRemoteStorage());
        Assertions.assertEquals(1, stats.getReusable());
        Assertions.assertEquals(p2Bytes, stats.getReusableBytesSingleReplica());
        Assertions.assertEquals(2, stats.getPartitions());
    }

    @Test
    public void testShadowStatsOnlyExcludeL0Passed() {
        // The unsupported cases are only counted for partitions that pass L0: a partition that fails L0 is
        // counted by the failed condition even in an atomic restore of an aggregate table.
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        RestoreJob atomicJob = newJob(jobInfo, null, true);
        atomicJob.computeReuseShadowStats(db);
        RestoreReuseShadowStats stats = atomicJob.getReuseShadowStats();
        Assertions.assertEquals(2, stats.getNoLineage());
        Assertions.assertEquals(0, stats.getL0PassedButAtomicRestore() + stats.getL0PassedButAggregateTable());
    }

    // ---------------------------------------------------------------------------------------------
    // Invalidating the lineage of the partitions overwritten in place
    // ---------------------------------------------------------------------------------------------

    private static final long V1 = 10;
    private static final long V2 = 20;

    // A backup of test_tbl2 taken in this cluster, with all partitions at the given version. The ids match
    // the backup meta made by backupMetaWithStaleLineage(), so the job can go through checkAndPrepareMeta.
    private BackupJobInfo selfBackupJobInfo(long version) {
        BackupJobInfo info = new BackupJobInfo();
        info.name = "snapshot_v" + version;
        info.backupTime = BACKUP_TIME + version;
        info.dbId = db.getId();
        info.dbName = db.getFullName();
        info.success = true;
        info.tableCommitSeqMap = Maps.newHashMap();
        info.tableCommitSeqMap.put(tbl2.getId(), SRC_COMMIT_SEQ + version);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = tbl2.getId();
        for (Partition part : tbl2.getPartitions()) {
            BackupPartitionInfo partInfo = partInfo(part.getId(), version);
            for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                BackupIndexInfo idxInfo = new BackupIndexInfo();
                idxInfo.id = index.getId();
                idxInfo.schemaHash = tbl2.getSchemaHashByIndexId(index.getId());
                partInfo.indexes.put(tbl2.getIndexNameById(index.getId()), idxInfo);
                for (Tablet tablet : index.getTablets()) {
                    idxInfo.sortedTabletInfoList.add(new BackupTabletInfo(tablet.getId(), Lists.newArrayList()));
                    idxInfo.tablets.put(tablet.getId(), Lists.newArrayList());
                }
            }
            tblInfo.partitions.put(part.getName(), partInfo);
        }
        info.backupOlapTableObjects.put(tbl2.getName(), tblInfo);
        return info;
    }

    private RestoreLineage selfLineage(BackupJobInfo info, Partition part, long restoreTime) {
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(tbl2.getName());
        return RestoreJob.buildRestoreLineage(info, tblInfo, tblInfo.getPartInfo(part.getName()), restoreTime);
    }

    // p1 and p2 were restored from the backup at V1 and not written since then.
    private BackupJobInfo restoredFromV1() {
        BackupJobInfo infoV1 = selfBackupJobInfo(V1);
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            part.updateVersionForRestore(V1);
            part.setRestoreLineage(selfLineage(infoV1, part, RESTORE_TIME));
        }
        return infoV1;
    }

    // A non-atomic restore of the backup at V2 onto the existing test_tbl2, after checkAndPrepareMeta.
    private RestoreJob prepareOverwriteJob(BackupJobInfo info) {
        // CatalogMocker does not set the range of p2, the restore job compares it with the backup meta.
        PartitionInfo partitionInfo = tbl2.getPartitionInfo();
        if (partitionInfo.getItem(CatalogMocker.TEST_PARTITION2_ID) == null) {
            partitionInfo.setItem(CatalogMocker.TEST_PARTITION2_ID, false,
                    partitionInfo.getItem(CatalogMocker.TEST_PARTITION1_ID));
        }
        RestoreJob restoreJob = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(),
                info, false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false,
                false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMetaWithStaleLineage());
        Deencapsulation.invoke(restoreJob, "checkAndPrepareMeta");
        Assertions.assertTrue(restoreJob.getStatus().ok(), restoreJob.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.CREATING, restoreJob.getState());
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(restoreJob, "restoredVersionInfo");
        Assertions.assertEquals(2, restoredVersionInfo.size());
        return restoreJob;
    }

    @Test
    public void testPrepareInvalidatesLineageOfOverwrittenPartitions() {
        restoredFromV1();
        RestoreJob jobV2 = prepareOverwriteJob(selfBackupJobInfo(V2));

        // The shadow statistics were computed with the old lineage, before it was cleared.
        RestoreReuseShadowStats stats = jobV2.getReuseShadowStats();
        Assertions.assertEquals(2, stats.getSourceVersionChanged());
        // The lineage of the partitions to overwrite is cleared, the data (version) is not changed yet.
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNull(p2().getRestoreLineage());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
    }

    @Test
    public void testCancelInCommittingLeavesNoLineage() {
        BackupJobInfo infoV1 = restoredFromV1();
        RestoreJob jobV2 = prepareOverwriteJob(selfBackupJobInfo(V2));

        // Cancelled after some tablets may have been moved: the version is still V1, but the data may not be.
        Deencapsulation.setField(jobV2, "state", RestoreJobState.COMMITTING);
        Assertions.assertTrue(jobV2.cancel().ok());
        Assertions.assertEquals(RestoreJobState.CANCELLED, jobV2.getState());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNull(p2().getRestoreLineage());

        // Restoring the backup at V1 again must not reuse them.
        RestoreJob jobV1 = newJob(infoV1, null, false);
        jobV1.computeReuseShadowStats(db);
        Assertions.assertEquals(2, jobV1.getReuseShadowStats().getNoLineage());
        Assertions.assertEquals(0, jobV1.getReuseShadowStats().getReusable());
    }

    @Test
    public void testCommitAfterPrepareWritesLineageAgain() {
        restoredFromV1();
        BackupJobInfo infoV2 = selfBackupJobInfo(V2);
        RestoreJob jobV2 = prepareOverwriteJob(infoV2);

        Status st = jobV2.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            Assertions.assertEquals(V2, part.getVisibleVersion());
            Assertions.assertEquals(selfLineage(infoV2, part, jobV2.getFinishedTime()), part.getRestoreLineage());
        }
    }

    @Test
    public void testReplayDownloadInvalidatesLineage() throws Exception {
        BackupJobInfo infoV1 = restoredFromV1();
        RestoreJob jobV2 = prepareOverwriteJob(selfBackupJobInfo(V2));
        // The DOWNLOAD edit log written by the master after the snapshots are made.
        Deencapsulation.setField(jobV2, "state", RestoreJobState.DOWNLOAD);
        RestoreJob replayed = writeAndRead(jobV2);

        // The follower still has the old lineage.
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            part.setRestoreLineage(selfLineage(infoV1, part, RESTORE_TIME));
        }
        replayed.setEnv(env);
        replayed.replayRun();
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNull(p2().getRestoreLineage());
    }

    @Test
    public void testShadowStatsSkippedInCloudMode() {
        makeBothPartitionsPassL0();
        String origDeployMode = Config.deploy_mode;
        try {
            Config.deploy_mode = "cloud";
            Assertions.assertTrue(Config.isCloudMode());
            job.computeReuseShadowStats(db);
            Assertions.assertNull(job.getReuseShadowStats());
            List<String> fullInfo = job.getFullInfo();
            Assertions.assertEquals(FeConstants.null_string, fullInfo.get(REUSE_ESTIMATE_COLUMN));
        } finally {
            Config.deploy_mode = origDeployMode;
        }
        job.computeReuseShadowStats(db);
        Assertions.assertEquals(2, job.getReuseShadowStats().getReusable());
    }
}
