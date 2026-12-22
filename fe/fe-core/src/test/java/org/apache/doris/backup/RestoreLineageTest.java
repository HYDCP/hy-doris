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

import org.apache.doris.alter.Alter;
import org.apache.doris.alter.SchemaChangeHandler;
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.RestoreStmt;
import org.apache.doris.analysis.ShowRestoreStmt;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.BackupJobInfo.BackupViewInfo;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.backup.RestoreReuseShadowStats.L0Verdict;
import org.apache.doris.backup.Status.ErrCode;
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
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.RestoreLineage;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.Frontend;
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
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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
        Mockito.when(env.getBackupHandler()).thenReturn(new BackupHandler(env));
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(Mockito.mock(SchemaChangeHandler.class));
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(db);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        AtomicLong nextId = new AtomicLong(90000);
        Mockito.when(env.getNextId()).thenAnswer(inv -> nextId.getAndIncrement());
        // the replicas are on backends that are alive and can make the local snapshot
        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        for (long beId : new long[] {CatalogMocker.BACKEND1_ID, CatalogMocker.BACKEND2_ID,
                CatalogMocker.BACKEND3_ID}) {
            Backend be = new Backend(beId, "be" + beId, 9050);
            be.setAlive(true);
            be.setRestoreReuseCapability(RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
            Mockito.when(systemInfo.getBackend(beId)).thenReturn(be);
        }
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);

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
        ArgumentCaptor<RestoreJob> loggedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
        Mockito.verify(editLog).logRestoreJob(loggedCaptor.capture());
        RestoreJob logged = loggedCaptor.getValue();
        Assertions.assertEquals(RestoreJobState.FINISHED, logged.getState());
        Assertions.assertEquals(RestoreJobState.FINISHED, job.getState());

        // The follower replays the FINISHED job from the edit log written above, and writes the same lineage.
        RestoreJob replayed = writeAndRead(logged);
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
        return selfBackupJobInfo(new BackupJobInfo(), version);
    }

    private BackupJobInfo selfBackupJobInfo(BackupJobInfo info, long version) {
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
        setTheRangeOfP2();
        return prepareMetaOfOverwriteJob(new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(),
                db.getFullName(), info, false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false,
                false, false, false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMetaWithStaleLineage()));
    }

    // The same, with a DDL that runs where the run of the job that finds the state COMMITTING has done its check of
    // the restored objects (checkIfNeedCancel), before it commits. gson does not write this job (it is anonymous).
    private RestoreJob prepareOverwriteJob(BackupJobInfo info, Runnable ddlAfterTheLastCheck) {
        setTheRangeOfP2();
        return prepareMetaOfOverwriteJob(new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(),
                db.getFullName(), info, false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false,
                false, false, false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMetaWithStaleLineage()) {
            @Override
            protected void checkIfNeedCancel() {
                super.checkIfNeedCancel();
                if (getState() == RestoreJobState.COMMITTING) {
                    ddlAfterTheLastCheck.run();
                }
            }
        });
    }

    // CatalogMocker does not set the range of p2, the restore job compares it with the backup meta.
    private void setTheRangeOfP2() {
        PartitionInfo partitionInfo = tbl2.getPartitionInfo();
        if (partitionInfo.getItem(CatalogMocker.TEST_PARTITION2_ID) == null) {
            partitionInfo.setItem(CatalogMocker.TEST_PARTITION2_ID, false,
                    partitionInfo.getItem(CatalogMocker.TEST_PARTITION1_ID));
        }
    }

    private RestoreJob prepareMetaOfOverwriteJob(RestoreJob restoreJob) {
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

    // ---------------------------------------------------------------------------------------------
    // The lineage and the state tokens are written to the objects the job restored, not to the names
    // ---------------------------------------------------------------------------------------------

    private static final String TOKEN_P1 = "token-of-p1";
    private static final String TOKEN_P2 = "token-of-p2";
    private static final String SWAPPED_NAME = "test_tbl2_swapped";

    private void backupHasStateTokens() {
        BackupOlapTableInfo tblInfo = jobInfo.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        tblInfo.getPartInfo(CatalogMocker.TEST_PARTITION1_NAME).stateToken = TOKEN_P1;
        tblInfo.getPartInfo(CatalogMocker.TEST_PARTITION2_NAME).stateToken = TOKEN_P2;
    }

    // p1 and p2 of test_tbl2 are overwritten by the restore, which sets their versions where it commits
    private void overwriteBothPartitions(RestoreJob restoreJob) {
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo =
                Deencapsulation.getField(restoreJob, "restoredVersionInfo");
        restoredVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
        restoredVersionInfo.put(tbl2.getId(), p2().getId(), SRC_P2_VERSION);
    }

    // A table that is not the one the job restored: it has the partitions of the same names, at the versions of the
    // backup, so that a partition of it adopts the state token of the backup if the job writes it.
    private OlapTable newForeignTbl2(long tableId) {
        OlapTable foreign = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        foreign.setId(tableId);
        foreign.getPartition(CatalogMocker.TEST_PARTITION1_NAME).updateVersionForRestore(SRC_P1_VERSION);
        foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME).updateVersionForRestore(SRC_P2_VERSION);
        return foreign;
    }

    // ALTER TABLE test_tbl2 REPLACE WITH TABLE other PROPERTIES("swap" = "true"), after the job has released the
    // tables: the table that the job restored has another name, and the other table is under the name now.
    private void swapWithForeign(OlapTable restored, OlapTable foreign) {
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        restored.setName(SWAPPED_NAME);
        Assertions.assertTrue(db.registerTable(restored));
        Assertions.assertTrue(db.registerTable(foreign));
    }

    // A job that a DDL runs in where the commit has set the tables to NORMAL: it releases their locks, and the lineage
    // is written after that.
    private RestoreJob newJobWithDdlAfterNormal(boolean isAtomicRestore, BackupMeta backupMeta, Runnable ddl) {
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), jobInfo, false,
                new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, isAtomicRestore,
                false, env, 20000, backupMeta) {
            @Override
            protected void setTableStateToNormalAndUpdateProperties(Database database, boolean committed,
                    boolean isReplay) {
                super.setTableStateToNormalAndUpdateProperties(database, committed, isReplay);
                ddl.run();
            }
        };
    }

    // The finished job as a follower reads it from the edit log, with the ids that the master recorded or without
    // them (a job that a frontend without the record committed).
    private RestoreJob persistedFinishedJobOf(RestoreJob master, boolean withRecord) throws Exception {
        BackupJobInfo masterJobInfo = Deencapsulation.getField(master, "jobInfo");
        boolean masterAtomic = Deencapsulation.getField(master, "isAtomicRestore");
        RestoreJob finished = newJob(masterJobInfo, null, masterAtomic);
        Deencapsulation.setField(finished, "state", RestoreJobState.FINISHED);
        Deencapsulation.setField(finished, "finishedTime", master.getFinishedTime());
        Deencapsulation.setField(finished, "stampStateTokens", Deencapsulation.getField(master, "stampStateTokens"));
        if (withRecord) {
            Deencapsulation.setField(finished, "restoredOlapTables",
                    Deencapsulation.getField(master, "restoredOlapTables"));
        }
        RestoreJob replayed = writeAndRead(finished);
        replayed.setEnv(env);
        return replayed;
    }

    private static void forgetStamps(OlapTable table) {
        table.setRestoreSource(null);
        for (Partition part : table.getPartitions()) {
            part.setRestoreLineage(null);
            part.setStateToken(null);
        }
    }

    private static void assertStamped(OlapTable restored, long restoreTime) {
        Assertions.assertTrue(restored.getRestoreSource().isSameSource(SRC_DB_ID, SRC_TBL_ID));
        Partition part1 = restored.getPartition(CatalogMocker.TEST_PARTITION1_NAME);
        Partition part2 = restored.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, restoreTime), part1.getRestoreLineage());
        Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime), part2.getRestoreLineage());
        Assertions.assertEquals(TOKEN_P1, PartitionStateToken.effective(part1));
        Assertions.assertEquals(TOKEN_P2, PartitionStateToken.effective(part2));
    }

    private static void assertNotStamped(OlapTable other) {
        Assertions.assertNull(other.getRestoreSource());
        for (Partition part : other.getPartitions()) {
            Assertions.assertNull(part.getRestoreLineage());
            Assertions.assertNull(part.getStateToken());
            Assertions.assertNull(PartitionStateToken.effective(part));
        }
    }

    // What checkAndPrepareMeta fixes for a table of the backup: the table that stands for it, and its partitions by the
    // name that they have in the backup. For the tests that start where the job commits, with the table as it is.
    private static void fixRestoredOlapTable(RestoreJob restoreJob, String backupTableName, OlapTable table) {
        RestoreJob.RestoredOlapTable restored = new RestoreJob.RestoredOlapTable(table.getId());
        BackupOlapTableInfo backupTblInfo = restoreJob.jobInfo.getOlapTableInfo(backupTableName);
        for (Partition part : table.getPartitions()) {
            if (backupTblInfo == null || backupTblInfo.containsPart(part.getName())) {
                restored.getPartitionIds().put(part.getName(), part.getId());
            }
        }
        Map<String, RestoreJob.RestoredOlapTable> fixed = Maps.newHashMap();
        fixed.put(backupTableName, restored);
        Deencapsulation.setField(restoreJob, "restoredOlapTables", fixed);
    }

    // the fixed partitions of p1 and p2 are the ids of the partitions of the table
    private static void assertRecordedPartitions(RestoreJob.RestoredOlapTable restored, OlapTable table) {
        for (String name : new String[] {CatalogMocker.TEST_PARTITION1_NAME, CatalogMocker.TEST_PARTITION2_NAME}) {
            Assertions.assertEquals(table.getPartition(name).getId(), (long) restored.getPartitionIds().get(name));
        }
    }

    @Test
    public void testPrepareFixesTheTableAndThePartitionsOfTheRestore() throws Exception {
        restoredFromV1();
        Assertions.assertNull(Deencapsulation.getField(job, "restoredOlapTables"));

        RestoreJob jobV2 = prepareOverwriteJob(selfBackupJobInfo(V2));

        // the existing table, and its partitions that are restored over, by the name that they have in the backup
        Map<String, RestoreJob.RestoredOlapTable> fixed = Deencapsulation.getField(jobV2, "restoredOlapTables");
        Assertions.assertEquals(1, fixed.size());
        RestoreJob.RestoredOlapTable restored = fixed.get(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(tbl2.getId(), restored.getTableId());
        Assertions.assertEquals(2, restored.getPartitionIds().size());
        assertRecordedPartitions(restored, tbl2);

        // persisted with the journals of the job, which the commit of the master and the replay read
        Map<String, RestoreJob.RestoredOlapTable> persisted =
                Deencapsulation.getField(writeAndRead(jobV2), "restoredOlapTables");
        Assertions.assertEquals(tbl2.getId(), persisted.get(CatalogMocker.TEST_TBL2_NAME).getTableId());
        assertRecordedPartitions(persisted.get(CatalogMocker.TEST_TBL2_NAME), tbl2);

        // a job that is cancelled stamps nothing
        Assertions.assertTrue(jobV2.cancel().ok());
        Assertions.assertNull(Deencapsulation.getField(jobV2, "restoredOlapTables"));
    }

    @Test
    public void testPrepareRefusesTheTableThatWasReplacedWhileItWasPrepared() {
        // DROP TABLE test_tbl2 FORCE and another table renamed to test_tbl2, after the table was set to RESTORE and
        // before the job looked at the tables under the database lock: the job does not restore over the other table
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        boolean[] ddlDone = new boolean[1];
        BackupJobInfo hooked = new BackupJobInfo() {
            @Override
            public String getAliasByOriginNameIfSet(String orig) {
                // asked for the view below, which the job looks at between its two looks at the tables
                if (orig.equals("hook_view") && !ddlDone[0]) {
                    ddlDone[0] = true;
                    db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
                    Assertions.assertTrue(db.registerTable(foreign));
                }
                return super.getAliasByOriginNameIfSet(orig);
            }
        };
        selfBackupJobInfo(hooked, V2);
        BackupJobInfo.BackupViewInfo hookView = new BackupJobInfo.BackupViewInfo();
        hookView.name = "hook_view";
        hooked.newBackupObjects.views.add(hookView);
        RestoreJob preparing = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(),
                hooked, false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false,
                false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMetaWithStaleLineage());

        Deencapsulation.invoke(preparing, "checkAndPrepareMeta");

        Assertions.assertTrue(ddlDone[0]);
        Assertions.assertFalse(preparing.getStatus().ok());
        Assertions.assertTrue(preparing.getStatus().getErrMsg().contains("dropped or replaced"),
                preparing.getStatus().getErrMsg());
        Assertions.assertNull(Deencapsulation.getField(preparing, "restoredOlapTables"));
        assertNotStamped(foreign);
    }

    @Test
    public void testCheckRestoredOlapTablesFindsTheFixedObjectsById() {
        // a job that was prepared without the record is not checked
        Assertions.assertTrue(job.checkRestoredOlapTables(db).ok());

        fixRestoredOlapTable(job, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Assertions.assertTrue(job.checkRestoredOlapTables(db).ok());

        // a partition that is not there any more
        Partition droppedP2 = p2();
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        idToPartition.remove(droppedP2.getId());
        nameToPartition.remove(droppedP2.getName());
        Status partitionDropped = job.checkRestoredOlapTables(db);
        Assertions.assertEquals(ErrCode.NOT_FOUND, partitionDropped.getErrCode());
        Assertions.assertTrue(partitionDropped.getErrMsg().contains("partition " + droppedP2.getName()),
                partitionDropped.getErrMsg());
        tbl2.addPartition(droppedP2);
        Assertions.assertTrue(job.checkRestoredOlapTables(db).ok());

        // the table was force dropped, and another table is under its name
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(newForeignTbl2(tbl2.getId() + 100)));
        Status tableReplaced = job.checkRestoredOlapTables(db);
        Assertions.assertEquals(ErrCode.NOT_FOUND, tableReplaced.getErrCode());
        Assertions.assertTrue(tableReplaced.getErrMsg().contains("table " + CatalogMocker.TEST_TBL2_NAME),
                tableReplaced.getErrMsg());
    }

    // The partitions that the restore adds to an existing table are added where the replicas are created, after the
    // table was fixed. A job that is prepared, and has a partition to add to test_tbl2.
    private RestoreJob prepareOverwriteJobWithPartitionToAdd() {
        RestoreJob preparing = prepareOverwriteJob(selfBackupJobInfo(V2));
        preparing.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, p1()));
        return preparing;
    }

    @Test
    public void testPartitionsAreNotAddedToTheTableThatReplacedTheFixedOne() {
        // DROP TABLE test_tbl2 FORCE and another table renamed to test_tbl2, before the replicas are created: the
        // partition is not added to the other table, and the job is cancelled
        RestoreJob racing = prepareOverwriteJobWithPartitionToAdd();
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        int partitionsOfForeign = foreign.getPartitions().size();
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(foreign));

        Deencapsulation.invoke(racing, "allReplicasCreated");

        Assertions.assertEquals(ErrCode.NOT_FOUND, racing.getStatus().getErrCode());
        Assertions.assertTrue(racing.getStatus().getErrMsg().contains("dropped or replaced"),
                racing.getStatus().getErrMsg());
        Assertions.assertEquals(partitionsOfForeign, foreign.getPartitions().size());
        Assertions.assertNotNull(foreign.getPartition(CatalogMocker.TEST_PARTITION1_NAME));
        Assertions.assertNotSame(p1(), foreign.getPartition(CatalogMocker.TEST_PARTITION1_NAME));
    }

    @Test
    public void testPartitionsAreNotAddedToTheTableThatWasDropped() {
        // DROP TABLE test_tbl2 FORCE, before the replicas are created: nothing is under the name
        RestoreJob dropped = prepareOverwriteJobWithPartitionToAdd();
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);

        Deencapsulation.invoke(dropped, "allReplicasCreated");

        Assertions.assertEquals(ErrCode.NOT_FOUND, dropped.getStatus().getErrCode());
        Assertions.assertTrue(dropped.getStatus().getErrMsg().contains("dropped or replaced"),
                dropped.getStatus().getErrMsg());
    }

    @Test
    public void testTheTableReplacedAfterTheLastCheckIsNotStampedAndTheJobIsCancelled() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            // the job is prepared, and is in COMMITTING with all its tablets committed. Between the last
            // checkIfNeedCancel() of its run and the commit, the table is force dropped and another table with the same
            // structure is renamed to its name.
            OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
            RestoreJob racing = prepareOverwriteJob(selfBackupJobInfo(V2), () -> {
                db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
                Assertions.assertTrue(db.registerTable(foreign));
            });
            Deencapsulation.setField(racing, "state", RestoreJobState.COMMITTING);

            racing.run();

            // The master does not commit: the table that the job fixed is not there. Nothing is written to the table
            // that is under the name, which has the partitions of the same names at the same versions.
            Assertions.assertEquals(RestoreJobState.CANCELLED, racing.getState());
            Assertions.assertTrue(racing.getStatus().getErrMsg().contains("dropped or replaced"),
                    racing.getStatus().getErrMsg());
            Assertions.assertSame(foreign, currentTbl2());
            assertNotStamped(foreign);
            Assertions.assertNull(Deencapsulation.getField(racing, "restoredOlapTables"));
            // the master logged the cancel and not the finish, there is nothing for a follower to stamp
            Mockito.verify(editLog).logRestoreJob(Mockito.same(racing));
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testCancelOfNewTableAfterDownloadKeepsReplacedTableOnMasterAndReplay() throws Exception {
        // Non-atomic restore creates a new table (in restoredTbls, fixed in rot). After DOWNLOAD is logged,
        // another session runs DROP TABLE FORCE + RENAME of an unrelated table (foreign) to the same name.
        // COMMITTING detects the missing fixed table id and cancels: both master cancel and follower replay
        // (via existingJob.replayCancel()) must unregister by id and keep the unrelated foreign table intact.
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
        Mockito.when(env.getResourceMgr()).thenReturn(Mockito.mock(ResourceMgr.class));

        OlapTable restoredNewTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        long restoredTblId = tbl2.getId() + 50;
        Deencapsulation.setField(restoredNewTbl, "id", restoredTblId);
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(restoredNewTbl));

        OlapTable foreign = newForeignTbl2(tbl2.getId() + 200);
        RestoreJob master = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(),
                selfBackupJobInfo(V2), false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false,
                false, false, false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, null);
        master.restoredTbls.add(restoredNewTbl);
        fixRestoredOlapTable(master, CatalogMocker.TEST_TBL2_NAME, restoredNewTbl);
        Deencapsulation.setField(master, "state", RestoreJobState.DOWNLOAD);

        // Follower's existingJob saved when DOWNLOAD was replayed (carries restoredTbls and rot).
        RestoreJob followerExistingJob = writeAndRead(master);
        followerExistingJob.setEnv(env);
        Assertions.assertNotNull(Deencapsulation.getField(followerExistingJob, "restoredOlapTables"));

        // Master advances to COMMITTING; before checkRestoredOlapTables, DROP TABLE FORCE + RENAME replaces
        // restoredNewTbl (id +50) with foreign (id +200) under the same name.
        Deencapsulation.setField(master, "state", RestoreJobState.COMMITTING);
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(foreign));

        master.run();

        Assertions.assertEquals(RestoreJobState.CANCELLED, master.getState());
        Assertions.assertTrue(master.getStatus().getErrMsg().contains("dropped or replaced"),
                master.getStatus().getErrMsg());
        Assertions.assertSame(foreign, db.getTableNullable(foreign.getId()));
        Assertions.assertSame(foreign, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertTrue(foreign.readLockIfExist());
        foreign.readUnlock();
        assertNotStamped(foreign);

        // Follower replays CANCELLED via BackupHandler -> existingJob.replayCancel(): foreign must remain intact.
        followerExistingJob.replayCancel();
        Assertions.assertSame(foreign, db.getTableNullable(foreign.getId()));
        Assertions.assertSame(foreign, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertTrue(foreign.readLockIfExist());
        foreign.readUnlock();

        // Normal cancel when the restored table was NOT replaced still unregisters it by id on master and replay.
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        restoredNewTbl.unmarkDropped();
        Assertions.assertTrue(db.registerTable(restoredNewTbl));
        RestoreJob normalMaster = newJob(selfBackupJobInfo(V2), null, false);
        normalMaster.restoredTbls.add(restoredNewTbl);
        fixRestoredOlapTable(normalMaster, CatalogMocker.TEST_TBL2_NAME, restoredNewTbl);
        Deencapsulation.setField(normalMaster, "state", RestoreJobState.DOWNLOAD);
        RestoreJob normalFollower = writeAndRead(normalMaster);
        normalFollower.setEnv(env);

        Assertions.assertTrue(normalMaster.cancel().ok());
        Assertions.assertNull(db.getTableNullable(restoredTblId));
        Assertions.assertNull(db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));

        restoredNewTbl.unmarkDropped();
        Assertions.assertTrue(db.registerTable(restoredNewTbl));
        normalFollower.replayCancel();
        Assertions.assertNull(db.getTableNullable(restoredTblId));
        Assertions.assertNull(db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
    }

    @Test
    public void testCancelOfNewPartitionAfterDownloadKeepsReplacedTableAndPartitionOnMasterAndReplay()
            throws Exception {
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
        Mockito.when(env.getResourceMgr()).thenReturn(Mockito.mock(ResourceMgr.class));

        // Case 1: restoredPartitions adds p2 to tbl2; after DOWNLOAD, tbl2 is DROP TABLE FORCE + replaced by
        // foreign (new table id) which also has a partition named p2. Both master cancel and follower replay
        // must keep foreign and its p2.
        Partition restoredP2 = p2();
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 200);
        Partition foreignP2 = foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
        Assertions.assertNotNull(foreignP2);

        RestoreJob master = newJob(selfBackupJobInfo(V2), null, false);
        master.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, restoredP2));
        fixRestoredOlapTable(master, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(master, "state", RestoreJobState.DOWNLOAD);
        RestoreJob followerExisting = writeAndRead(master);
        followerExisting.setEnv(env);

        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(foreign));

        Assertions.assertTrue(master.cancel().ok());
        Assertions.assertSame(foreign, db.getTableNullable(foreign.getId()));
        Assertions.assertSame(foreignP2, foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME));

        followerExisting.replayCancel();
        Assertions.assertSame(foreign, db.getTableNullable(foreign.getId()));
        Assertions.assertSame(foreignP2, foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME));

        // Case 2 (synthetic defensive regression): tbl2 still exists, but p2 was dropped and replaced by another
        // partition named p2 (different id). Both master cancel and follower replay must keep the replacement.
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        tbl2.unmarkDropped();
        Assertions.assertTrue(db.registerTable(tbl2));
        RestoreJob master2 = newJob(selfBackupJobInfo(V2), null, false);
        master2.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, restoredP2));
        fixRestoredOlapTable(master2, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(master2, "state", RestoreJobState.DOWNLOAD);
        RestoreJob followerExisting2 = writeAndRead(master2);
        followerExisting2.setEnv(env);

        Partition replacedP2 = new Partition(restoredP2.getId() + 1000, restoredP2.getName(),
                restoredP2.getBaseIndex(), restoredP2.getDistributionInfo());
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        idToPartition.remove(restoredP2.getId());
        nameToPartition.remove(restoredP2.getName());
        tbl2.addPartition(replacedP2);

        Assertions.assertTrue(master2.cancel().ok());
        Assertions.assertSame(replacedP2, tbl2.getPartition(CatalogMocker.TEST_PARTITION2_NAME));

        followerExisting2.replayCancel();
        Assertions.assertSame(replacedP2, tbl2.getPartition(CatalogMocker.TEST_PARTITION2_NAME));

        // Case 3 (normal cancel): tbl2 and p2 were NOT replaced; both master cancel and follower replay must
        // actually drop p2 by id via rot while keeping tbl2 and p1 intact.
        idToPartition.remove(replacedP2.getId());
        nameToPartition.remove(replacedP2.getName());
        tbl2.addPartition(restoredP2);
        RestoreJob normalMaster = newJob(selfBackupJobInfo(V2), null, false);
        normalMaster.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, restoredP2));
        fixRestoredOlapTable(normalMaster, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(normalMaster, "state", RestoreJobState.DOWNLOAD);
        RestoreJob normalFollower = writeAndRead(normalMaster);
        normalFollower.setEnv(env);

        Assertions.assertTrue(normalMaster.cancel().ok());
        Assertions.assertSame(tbl2, db.getTableNullable(tbl2.getId()));
        Assertions.assertNull(tbl2.getPartition(restoredP2.getId()));
        Assertions.assertNotNull(tbl2.getPartition(CatalogMocker.TEST_PARTITION1_NAME));

        tbl2.addPartition(restoredP2);
        normalFollower.replayCancel();
        Assertions.assertSame(tbl2, db.getTableNullable(tbl2.getId()));
        Assertions.assertNull(tbl2.getPartition(restoredP2.getId()));
        Assertions.assertNotNull(tbl2.getPartition(CatalogMocker.TEST_PARTITION1_NAME));
    }

    @Test
    public void testStampSkipsTheTableSwappedAfterTheStateIsNormal() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
            RestoreJob swappingJob = newJobWithDdlAfterNormal(false, null, () -> swapWithForeign(tbl2, foreign));
            fixRestoredOlapTable(swappingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
            overwriteBothPartitions(swappingJob);

            Status st = swappingJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            long restoreTime = swappingJob.getFinishedTime();
            // the DDL ran in the commit: the name stands for the other table now
            Assertions.assertSame(foreign, currentTbl2());
            Assertions.assertSame(tbl2, db.getTableNullable(SWAPPED_NAME));

            // what the job restored has the lineage and the token of the backup, what is under the name has nothing
            assertStamped(tbl2, restoreTime);
            assertNotStamped(foreign);

            // The follower replays the DDL first, then the job from the edit log: the same objects get the stamps.
            forgetStamps(tbl2);
            RestoreJob replayed = persistedFinishedJobOf(swappingJob, true);
            replayed.replayRun();
            assertStamped(tbl2, restoreTime);
            assertNotStamped(foreign);
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testStampSkipsThePartitionReplacedAfterTheStateIsNormal() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            Partition[] replacement = new Partition[1];
            RestoreJob replacingJob = newJobWithDdlAfterNormal(false, null, () -> {
                // TRUNCATE TABLE test_tbl2 PARTITION p1, or an INSERT OVERWRITE: another partition of the name
                Partition old = p1();
                Partition fresh = new Partition(old.getId() + 1000, old.getName(), old.getBaseIndex(),
                        old.getDistributionInfo());
                fresh.updateVersionForRestore(SRC_P1_VERSION);
                Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
                Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
                idToPartition.remove(old.getId());
                nameToPartition.remove(old.getName());
                tbl2.addPartition(fresh);
                replacement[0] = fresh;
            });
            fixRestoredOlapTable(replacingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
            overwriteBothPartitions(replacingJob);

            Status st = replacingJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            long restoreTime = replacingJob.getFinishedTime();

            // the partition under the name of p1 is not the one the job restored
            Assertions.assertSame(replacement[0], p1());
            Assertions.assertNull(replacement[0].getRestoreLineage());
            Assertions.assertNull(replacement[0].getStateToken());
            Assertions.assertNull(PartitionStateToken.effective(replacement[0]));
            // p2 is, and so is the table
            Assertions.assertTrue(tbl2.getRestoreSource().isSameSource(SRC_DB_ID, SRC_TBL_ID));
            Assertions.assertEquals(expectedLineage(SRC_P2_ID, SRC_P2_VERSION, restoreTime), p2().getRestoreLineage());
            Assertions.assertEquals(TOKEN_P2, PartitionStateToken.effective(p2()));
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testStampOfAnAtomicRestoreSkipsTheTableSwappedAfterTheReplace() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            BackupMeta backupMeta = backupMetaWithStaleLineage();
            OlapTable stagingTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
            stagingTbl.setId(tbl2.getId() + 100);
            stagingTbl.setName(RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL2_NAME));
            stagingTbl.getPartition(CatalogMocker.TEST_PARTITION1_NAME).updateVersionForRestore(SRC_P1_VERSION);
            stagingTbl.getPartition(CatalogMocker.TEST_PARTITION2_NAME).updateVersionForRestore(SRC_P2_VERSION);
            db.registerTable(stagingTbl);
            OlapTable foreign = newForeignTbl2(tbl2.getId() + 200);
            RestoreJob atomicJob = newJobWithDdlAfterNormal(true, backupMeta,
                    () -> swapWithForeign(stagingTbl, foreign));
            fixRestoredOlapTable(atomicJob, CatalogMocker.TEST_TBL2_NAME, stagingTbl);
            atomicJob.clearRestoreLineageInBackupMeta();

            Status st = atomicJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());

            // the staging table replaced the table, and then the DDL swapped it with the other table
            Assertions.assertSame(foreign, currentTbl2());
            Assertions.assertSame(stagingTbl, db.getTableNullable(SWAPPED_NAME));
            assertStamped(stagingTbl, atomicJob.getFinishedTime());
            assertNotStamped(foreign);
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testPropertiesOfTheCommitAreSetOfTheRestoredTableNotOfTheName() {
        // The table that the job restored was swapped with another one after the master released the tables, and the
        // replay of the job runs after the journal of the DDL: is_being_synced is set on the restored table only.
        Deencapsulation.setField(job, "isBeingSynced", true);
        fixRestoredOlapTable(job, CatalogMocker.TEST_TBL2_NAME, tbl2);
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        swapWithForeign(tbl2, foreign);
        Assertions.assertFalse(tbl2.isBeingSynced());
        Assertions.assertFalse(foreign.isBeingSynced());

        job.setTableStateToNormalAndUpdateProperties(db, true, true /* replay */);

        Assertions.assertTrue(tbl2.isBeingSynced());
        Assertions.assertFalse(foreign.isBeingSynced());
    }

    @Test
    public void testPropertiesOfTheCommitOfAJobWithoutTheRecordAreSetByName() {
        // A job that a frontend without the record committed is replayed by name, as before
        Deencapsulation.setField(job, "isBeingSynced", true);
        Assertions.assertNull(Deencapsulation.getField(job, "restoredOlapTables"));
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        swapWithForeign(tbl2, foreign);

        job.setTableStateToNormalAndUpdateProperties(db, true, true /* replay */);

        Assertions.assertTrue(foreign.isBeingSynced());
        Assertions.assertFalse(tbl2.isBeingSynced());
    }

    @Test
    public void testRollbackAfterTheRecordSetsTheTableBeingReplacedBackByName() {
        // An atomic restore that has recorded the tables and fails before it replaces them: the recorded tables are
        // the staging tables, and what the rollback sets back is the table that has the name, the one being replaced
        BackupMeta backupMeta = backupMetaWithStaleLineage();
        OlapTable stagingTbl = (OlapTable) backupMeta.getTable(CatalogMocker.TEST_TBL2_NAME);
        stagingTbl.setId(tbl2.getId() + 100);
        stagingTbl.setName(RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL2_NAME));
        db.registerTable(stagingTbl);
        tbl2.setInAtomicRestore();
        RestoreJob atomicJob = newJob(jobInfo, backupMeta, true);
        fixRestoredOlapTable(atomicJob, CatalogMocker.TEST_TBL2_NAME, stagingTbl);
        Map<String, RestoreJob.RestoredOlapTable> recorded = Deencapsulation.getField(atomicJob, "restoredOlapTables");
        Assertions.assertEquals(stagingTbl.getId(), recorded.get(CatalogMocker.TEST_TBL2_NAME).getTableId());
        Assertions.assertTrue(tbl2.isInAtomicRestore());

        atomicJob.setTableStateToNormalAndUpdateProperties(db, false /* rollback */, false);

        Assertions.assertFalse(tbl2.isInAtomicRestore());
    }

    // The backup has p1 only, so p2 of a table that the job restored is not in it, and the job cleans it
    private void backupHasP1Only() {
        jobInfo.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).partitions.remove(CatalogMocker.TEST_PARTITION2_NAME);
    }

    private void verifyCleanedP2Of(OlapTable table, int times) throws Exception {
        Mockito.verify(catalog, Mockito.times(times)).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(table),
                Mockito.eq(CatalogMocker.TEST_PARTITION2_NAME), Mockito.anyBoolean(), Mockito.anyBoolean());
    }

    @Test
    public void testCleanDropsThePartitionsNotInTheBackupOfTheRestoredTable() throws Exception {
        backupHasP1Only();
        Deencapsulation.setField(job, "isCleanPartitions", true);

        Status st = job.allTabletCommitted(false /* not replay */);

        Assertions.assertTrue(st.ok(), st.toString());
        verifyCleanedP2Of(tbl2, 1);
    }

    @Test
    public void testCleanSkipsTheTableSwappedAfterTheStateIsNormal() throws Exception {
        backupHasP1Only();
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        RestoreJob swappingJob = newJobWithDdlAfterNormal(false, null, () -> swapWithForeign(tbl2, foreign));
        fixRestoredOlapTable(swappingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(swappingJob, "isCleanPartitions", true);

        Status st = swappingJob.allTabletCommitted(false /* not replay */);

        Assertions.assertTrue(st.ok(), st.toString());
        // the DDL ran in the commit: the table under the name is not what the job restored, and keeps its p2
        Assertions.assertSame(foreign, currentTbl2());
        Assertions.assertSame(tbl2, db.getTableNullable(SWAPPED_NAME));
        verifyCleanedP2Of(foreign, 0);
    }

    @Test
    public void testReplayedCleanSkipsTheTableSwappedBeforeTheJob() throws Exception {
        backupHasP1Only();
        RestoreJob master = newJob(jobInfo, null, false);
        fixRestoredOlapTable(master, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Assertions.assertTrue(master.allTabletCommitted(false /* not replay */).ok());
        Mockito.clearInvocations(catalog);

        // the follower replays the DDL that the master logged before the job
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        swapWithForeign(tbl2, foreign);

        // with the ids that the master recorded, the table under the name is left alone
        RestoreJob withRecord = persistedFinishedJobOf(master, true);
        Deencapsulation.setField(withRecord, "isCleanPartitions", true);
        withRecord.replayRun();
        verifyCleanedP2Of(foreign, 0);

        // a job that a frontend without the record committed cleans what is under the name, as before
        RestoreJob withoutRecord = persistedFinishedJobOf(master, false);
        Deencapsulation.setField(withoutRecord, "isCleanPartitions", true);
        withoutRecord.replayRun();
        verifyCleanedP2Of(foreign, 1);
    }

    // RESTORE ... ON (test_tbl2 AS orders_new) with clean_tables: the restored table is under the alias, and test_tbl is
    // a table that has nothing to do with the restore.
    private OlapTable restoredAsAliasWithAnUnrelatedTable() {
        jobInfo.setAlias(CatalogMocker.TEST_TBL2_NAME, "orders_new");
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        tbl2.setName("orders_new");
        Assertions.assertTrue(db.registerTable(tbl2));
        OlapTable unrelated = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unrelated);
        return unrelated;
    }

    private void verifyTableDropped(OlapTable table, int times) throws Exception {
        Mockito.verify(catalog, Mockito.times(times)).dropTableWithoutCheck(Mockito.eq(db), Mockito.same(table),
                Mockito.anyBoolean(), Mockito.anyBoolean());
    }

    @Test
    public void testCleanTablesKeepsTheTableThatWasRestoredAsAnAlias() throws Exception {
        OlapTable unrelated = restoredAsAliasWithAnUnrelatedTable();
        Deencapsulation.setField(job, "isCleanTables", true);
        fixRestoredOlapTable(job, CatalogMocker.TEST_TBL2_NAME, tbl2);

        Status st = job.allTabletCommitted(false /* not replay */);

        Assertions.assertTrue(st.ok(), st.toString());
        // the table that has nothing to do with the restore is cleaned, the one that was restored as the alias is not
        verifyTableDropped(unrelated, 1);
        verifyTableDropped(tbl2, 0);

        // the replay of the job does the same
        Mockito.clearInvocations(catalog);
        RestoreJob replayed = persistedFinishedJobOf(job, true);
        Deencapsulation.setField(replayed, "isCleanTables", true);
        replayed.replayRun();
        verifyTableDropped(unrelated, 1);
        verifyTableDropped(tbl2, 0);
    }

    @Test
    public void testLegacyFinishedReplayMatchesOldMasterDropsWithoutExtraTableOrViewDrop() throws Exception {
        // Rolling upgrade: an old master without restoredOlapTables matched both OLAP tables and views by exact
        // backup name (not alias). A follower replaying that legacy FINISHED journal must apply the exact same rule:
        // keep original-named objects and drop alias-named/unrelated objects, matching the old master's catalog state.
        OlapTable unrelated = restoredAsAliasWithAnUnrelatedTable();
        // Original-named table that still existed in db (kept by old master because its name is in backupOlapTableObjects)
        OlapTable origNamedTable = newForeignTbl2(tbl2.getId() + 200);
        origNamedTable.setName(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(origNamedTable));

        // Backup also contains a view restored under an alias, while both original and alias views exist in db.
        BackupViewInfo backupViewInfo = new BackupViewInfo();
        backupViewInfo.id = 90001L;
        backupViewInfo.name = "v_orig";
        jobInfo.newBackupObjects.views.add(backupViewInfo);
        jobInfo.setAlias("v_orig", "v_alias");
        View origNamedView = new View(90001L, "v_orig", Lists.newArrayList());
        View aliasNamedView = new View(90002L, "v_alias", Lists.newArrayList());
        Assertions.assertTrue(db.registerTable(origNamedView));
        Assertions.assertTrue(db.registerTable(aliasNamedView));

        // Legacy FINISHED replay (restoredOlapTables == null): matches exact backup names only.
        Deencapsulation.setField(job, "isCleanTables", true);
        Assertions.assertNull(Deencapsulation.getField(job, "restoredOlapTables"));
        RestoreJob legacyReplayed = persistedFinishedJobOf(job, false);
        Deencapsulation.setField(legacyReplayed, "isCleanTables", true);
        Assertions.assertNull(Deencapsulation.getField(legacyReplayed, "restoredOlapTables"));

        legacyReplayed.replayRun();
        verifyTableDropped(origNamedTable, 0);
        Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db), Mockito.same(origNamedView),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        verifyTableDropped(tbl2, 1);
        Mockito.verify(catalog, Mockito.times(1)).dropTableWithoutCheck(Mockito.eq(db), Mockito.same(aliasNamedView),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        verifyTableDropped(unrelated, 1);

        // New job (restoredOlapTables != null): keeps restored table by id and restored view by alias.
        Mockito.clearInvocations(catalog);
        RestoreJob newMasterJob = newJob(jobInfo, null, false);
        Deencapsulation.setField(newMasterJob, "isCleanTables", true);
        fixRestoredOlapTable(newMasterJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Status st2 = newMasterJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st2.ok(), st2.toString());
        verifyTableDropped(tbl2, 0);
        Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db), Mockito.same(aliasNamedView),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        verifyTableDropped(origNamedTable, 1);
        Mockito.verify(catalog, Mockito.times(1)).dropTableWithoutCheck(Mockito.eq(db), Mockito.same(origNamedView),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        verifyTableDropped(unrelated, 1);
    }

    @Test
    public void testCleanTablesSkipsTheTableThatTookTheAliasAfterTheRestore() throws Exception {
        // the table restored as the alias was swapped with another table of the same name after the job released it:
        // the other one is neither a table of the restore to clean, nor a table that is not in the backup
        OlapTable unrelated = restoredAsAliasWithAnUnrelatedTable();
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 100);
        foreign.setName("orders_new");
        RestoreJob swappingJob = newJobWithDdlAfterNormal(false, null, () -> {
            db.unregisterTable("orders_new");
            tbl2.setName(SWAPPED_NAME);
            Assertions.assertTrue(db.registerTable(tbl2));
            Assertions.assertTrue(db.registerTable(foreign));
        });
        fixRestoredOlapTable(swappingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(swappingJob, "isCleanTables", true);
        Assertions.assertTrue(swappingJob.allTabletCommitted(false /* not replay */).ok());

        verifyTableDropped(unrelated, 1);
        verifyTableDropped(foreign, 0);
        verifyTableDropped(tbl2, 0);
    }

    @Test
    public void testCleanPartitionsKeepsTheSolePartitionOfAnUnpartitionedTableRestoredAsAnAlias() throws Exception {
        // RESTORE ... ON (test_tbl AS orders_new) with clean_partitions=true, clean_tables=false:
        // test_tbl is UNPARTITIONED; setName("orders_new") renames its sole partition to "orders_new" while
        // backupTableInfo and rot still key the partition under the backup partition name "test_tbl".
        OlapTable unpartTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unpartTbl);
        long solePartId = CatalogMocker.TEST_SINGLE_PARTITION_ID;
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId));

        BackupJobInfo unpartJobInfo = new BackupJobInfo();
        unpartJobInfo.name = "snapshot_unpart";
        unpartJobInfo.backupTime = BACKUP_TIME;
        unpartJobInfo.dbId = SRC_DB_ID;
        unpartJobInfo.dbName = "src_db";
        unpartJobInfo.success = true;
        BackupOlapTableInfo unpartTblInfo = new BackupOlapTableInfo();
        unpartTblInfo.id = SRC_TBL_ID + 1;
        unpartTblInfo.partitions.put(CatalogMocker.TEST_SINGLE_PARTITION_NAME, partInfo(SRC_P1_ID, SRC_P1_VERSION));
        unpartJobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, unpartTblInfo);
        unpartJobInfo.setAlias(CatalogMocker.TEST_TBL_NAME, "orders_new");

        RestoreJob unpartJob = newJob(unpartJobInfo, null, false);
        Deencapsulation.setField(unpartJob, "isCleanPartitions", true);
        Deencapsulation.setField(unpartJob, "isCleanTables", false);
        // Record rot before setName(), matching checkAndPrepareMeta(): partition key is "test_tbl", id is solePartId.
        fixRestoredOlapTable(unpartJob, CatalogMocker.TEST_TBL_NAME, unpartTbl);
        db.unregisterTable(CatalogMocker.TEST_TBL_NAME);
        unpartTbl.setName("orders_new");
        Assertions.assertTrue(db.registerTable(unpartTbl));
        Assertions.assertEquals("orders_new", unpartTbl.getPartition(solePartId).getName());

        // Master commit must keep the sole partition and never call dropPartitionWithoutCheck on it.
        Status st = unpartJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(unpartTbl),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertEquals(1, unpartTbl.getPartitions().size());
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId));
        Assertions.assertEquals("orders_new", unpartTbl.getPartition(solePartId).getName());

        // FINISHED replay with rot must also keep the sole partition.
        Mockito.clearInvocations(catalog);
        RestoreJob replayedWithRecord = persistedFinishedJobOf(unpartJob, true);
        Deencapsulation.setField(replayedWithRecord, "isCleanPartitions", true);
        replayedWithRecord.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(unpartTbl),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertEquals(1, unpartTbl.getPartitions().size());
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId));

        // FINISHED replay of an older job without rot must also keep the sole partition.
        Mockito.clearInvocations(catalog);
        RestoreJob replayedWithoutRecord = persistedFinishedJobOf(unpartJob, false);
        Deencapsulation.setField(replayedWithoutRecord, "isCleanPartitions", true);
        replayedWithoutRecord.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(unpartTbl),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertEquals(1, unpartTbl.getPartitions().size());
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId));
    }

    @Test
    public void testAtomicCleanPartitionsKeepsTheSolePartitionOfAnUnpartitionedTableRestoredAsAnAlias()
            throws Exception {
        // Atomic restore: RESTORE ... ON (test_tbl AS orders_new) with atomic_restore=true, clean_partitions=true.
        // The staging table is renamed to __doris_atomic_restore_... during prepare and then to orders_new on commit,
        // renaming its sole partition to orders_new while backupTableInfo and rot key it under "test_tbl".
        OlapTable unpartTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unpartTbl);
        long solePartId = CatalogMocker.TEST_SINGLE_PARTITION_ID;

        BackupJobInfo unpartJobInfo = new BackupJobInfo();
        unpartJobInfo.name = "snapshot_unpart_atomic";
        unpartJobInfo.backupTime = BACKUP_TIME;
        unpartJobInfo.dbId = SRC_DB_ID;
        unpartJobInfo.dbName = "src_db";
        unpartJobInfo.success = true;
        BackupOlapTableInfo unpartTblInfo = new BackupOlapTableInfo();
        unpartTblInfo.id = SRC_TBL_ID + 1;
        unpartTblInfo.partitions.put(CatalogMocker.TEST_SINGLE_PARTITION_NAME, partInfo(SRC_P1_ID, SRC_P1_VERSION));
        unpartJobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, unpartTblInfo);
        unpartJobInfo.setAlias(CatalogMocker.TEST_TBL_NAME, "orders_new");

        String atomicTempName = RestoreJob.tableAliasWithAtomicRestore("orders_new");
        RestoreJob atomicJob = newJob(unpartJobInfo, null, true);
        Deencapsulation.setField(atomicJob, "isCleanPartitions", true);
        Deencapsulation.setField(atomicJob, "isCleanTables", false);
        // Record rot before setName() renames the staging table and its sole partition.
        fixRestoredOlapTable(atomicJob, CatalogMocker.TEST_TBL_NAME, unpartTbl);
        db.unregisterTable(CatalogMocker.TEST_TBL_NAME);
        unpartTbl.setName(atomicTempName);
        Assertions.assertTrue(db.registerTable(unpartTbl));

        // Master commit replaces staging -> orders_new, stamps lineage, and skips partition cleanup for UNPARTITIONED.
        Status st = atomicJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(unpartTbl),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertSame(unpartTbl, db.getTableNullable("orders_new"));
        Assertions.assertEquals(1, unpartTbl.getPartitions().size());
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId));
        Assertions.assertEquals("orders_new", unpartTbl.getPartition(solePartId).getName());
        Assertions.assertNotNull(unpartTbl.getPartition(solePartId).getRestoreLineage());

        // FINISHED replay with rot and without rot must both keep the sole partition.
        for (boolean withRecord : new boolean[] {true, false}) {
            Mockito.clearInvocations(catalog);
            db.unregisterTable("orders_new");
            unpartTbl.setName(atomicTempName);
            Assertions.assertTrue(db.registerTable(unpartTbl));
            RestoreJob replayed = persistedFinishedJobOf(atomicJob, withRecord);
            Deencapsulation.setField(replayed, "isCleanPartitions", true);
            replayed.replayRun();
            Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(unpartTbl),
                    Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
            Assertions.assertSame(unpartTbl, db.getTableNullable("orders_new"));
            Assertions.assertEquals(1, unpartTbl.getPartitions().size());
            Assertions.assertNotNull(unpartTbl.getPartition(solePartId));
            Assertions.assertEquals("orders_new", unpartTbl.getPartition(solePartId).getName());
        }
    }

    @Test
    public void testCleanPartitionsKeepsTheSolePartitionOfAnUnpartitionedTableUnderLowerCaseTableNames()
            throws Exception {
        // Backup table name has uppercase letters ("Test_Tbl"), local restored table is stored as "test_tbl"
        // under lower_case_table_names = 1 (stored lower case) or 2 (case insensitive).
        OlapTable unpartTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unpartTbl);
        long solePartId = CatalogMocker.TEST_SINGLE_PARTITION_ID;

        String upperBackupName = "Test_Tbl";
        BackupJobInfo unpartJobInfo = new BackupJobInfo();
        unpartJobInfo.name = "snapshot_unpart_lower";
        unpartJobInfo.backupTime = BACKUP_TIME;
        unpartJobInfo.dbId = SRC_DB_ID;
        unpartJobInfo.dbName = "src_db";
        unpartJobInfo.success = true;
        BackupOlapTableInfo unpartTblInfo = new BackupOlapTableInfo();
        unpartTblInfo.id = SRC_TBL_ID + 2;
        unpartTblInfo.partitions.put(upperBackupName, partInfo(SRC_P1_ID, SRC_P1_VERSION));
        unpartJobInfo.backupOlapTableObjects.put(upperBackupName, unpartTblInfo);

        for (boolean storedLower : new boolean[] {true, false}) {
            mockedEnvStatic.when(Env::isStoredTableNamesLowerCase).thenReturn(storedLower);
            mockedEnvStatic.when(Env::isTableNamesCaseInsensitive).thenReturn(!storedLower);

            RestoreJob unpartJob = newJob(unpartJobInfo, null, false);
            Deencapsulation.setField(unpartJob, "isCleanPartitions", true);
            Deencapsulation.setField(unpartJob, "isCleanTables", true);
            Map<String, RestoreJob.RestoredOlapTable> recorded = Maps.newHashMap();
            RestoreJob.RestoredOlapTable rot = new RestoreJob.RestoredOlapTable(unpartTbl.getId());
            rot.getPartitionIds().put(upperBackupName, solePartId);
            recorded.put(upperBackupName, rot);
            Deencapsulation.setField(unpartJob, "restoredOlapTables", recorded);

            Mockito.clearInvocations(catalog);
            Status st = unpartJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db),
                    Mockito.same(unpartTbl), Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
            Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db),
                    Mockito.same(unpartTbl), Mockito.anyBoolean(), Mockito.anyBoolean());
            Assertions.assertEquals(1, unpartTbl.getPartitions().size());
            Assertions.assertNotNull(unpartTbl.getPartition(solePartId));

            // FINISHED replay with rot keeps the table and its sole partition under case-insensitive matching;
            // legacy replay without rot uses exact backup name matching (so old master's clean_tables=true drops
            // the lowercase table "test_tbl" when backup key is "Test_Tbl", and replay must match old master).
            for (boolean withRecord : new boolean[] {true, false}) {
                Mockito.clearInvocations(catalog);
                RestoreJob replayed = persistedFinishedJobOf(unpartJob, withRecord);
                Deencapsulation.setField(replayed, "isCleanPartitions", true);
                Deencapsulation.setField(replayed, "isCleanTables", true);
                replayed.replayRun();
                Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db),
                        Mockito.same(unpartTbl), Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
                Mockito.verify(catalog, Mockito.times(withRecord ? 0 : 1)).dropTableWithoutCheck(Mockito.eq(db),
                        Mockito.same(unpartTbl), Mockito.anyBoolean(), Mockito.anyBoolean());
                Assertions.assertEquals(1, unpartTbl.getPartitions().size());
                Assertions.assertNotNull(unpartTbl.getPartition(solePartId));
            }
        }
        mockedEnvStatic.when(Env::isStoredTableNamesLowerCase).thenReturn(false);
        mockedEnvStatic.when(Env::isTableNamesCaseInsensitive).thenReturn(false);
    }

    @Test
    public void testCleanPartitionsOfAliasedPartitionedTableDropsExtraAndKeepsReplacedAndRenamed() throws Exception {
        // Backup has p1 only; tbl2 is restored as alias orders_new with clean_partitions=true.
        // p2 is extra and must be dropped; a partition replaced under the backup name p1 (new id) must be kept.
        backupHasP1Only();
        restoredAsAliasWithAnUnrelatedTable();
        RestoreJob replacingJob = newJobWithDdlAfterNormal(false, null, () -> {
            Partition old = p1();
            Partition fresh = new Partition(old.getId() + 1000, old.getName(), old.getBaseIndex(),
                    old.getDistributionInfo());
            Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
            Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
            idToPartition.remove(old.getId());
            nameToPartition.remove(old.getName());
            tbl2.addPartition(fresh);
        });
        fixRestoredOlapTable(replacingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(replacingJob, "isCleanPartitions", true);

        Status st = replacingJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        verifyCleanedP2Of(tbl2, 1);
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(tbl2),
                Mockito.eq(CatalogMocker.TEST_PARTITION1_NAME), Mockito.anyBoolean(), Mockito.anyBoolean());

        // If the restored partition p1 was renamed after NORMAL (same id, new name), it is kept by its id in rot.
        Mockito.clearInvocations(catalog);
        Partition currentP1 = p1();
        RestoreJob renamingJob = newJobWithDdlAfterNormal(false, null, () -> {
            Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
            nameToPartition.remove(currentP1.getName());
            currentP1.setName("p1_renamed");
            nameToPartition.put("p1_renamed", currentP1);
        });
        fixRestoredOlapTable(renamingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(renamingJob, "isCleanPartitions", true);

        Status st2 = renamingJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st2.ok(), st2.toString());
        verifyCleanedP2Of(tbl2, 1);
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(tbl2),
                Mockito.eq("p1_renamed"), Mockito.anyBoolean(), Mockito.anyBoolean());
    }

    @Test
    public void testReplayOfAJobWithoutTheRecordStampsByName() throws Exception {
        // A job that a frontend without the record committed is replayed by name, which is the same objects when no
        // DDL ran in between: the result is the same as with the record.
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            RestoreJob master = newJob(jobInfo, null, false);
            overwriteBothPartitions(master);
            Assertions.assertTrue(master.allTabletCommitted(false /* not replay */).ok());
            long restoreTime = master.getFinishedTime();
            assertStamped(tbl2, restoreTime);

            RestoreJob withoutRecord = persistedFinishedJobOf(master, false);
            Assertions.assertNull(Deencapsulation.getField(withoutRecord, "restoredOlapTables"));
            forgetStamps(tbl2);
            withoutRecord.replayRun();
            assertStamped(tbl2, restoreTime);

            fixRestoredOlapTable(master, CatalogMocker.TEST_TBL2_NAME, tbl2);
            RestoreJob withRecord = persistedFinishedJobOf(master, true);
            Assertions.assertNotNull(Deencapsulation.getField(withRecord, "restoredOlapTables"));
            forgetStamps(tbl2);
            withRecord.replayRun();
            assertStamped(tbl2, restoreTime);
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testRecordedObjectsArePersistedWithTheJob() throws Exception {
        // not prepared: nothing is fixed, and nothing is read back
        Assertions.assertNull(Deencapsulation.getField(writeAndRead(job), "restoredOlapTables"));

        fixRestoredOlapTable(job, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Map<String, RestoreJob.RestoredOlapTable> recorded =
                Deencapsulation.getField(writeAndRead(job), "restoredOlapTables");
        Assertions.assertEquals(1, recorded.size());
        RestoreJob.RestoredOlapTable restored = recorded.get(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(tbl2.getId(), restored.getTableId());
        assertRecordedPartitions(restored, tbl2);

        // a record of nothing (a restore of views only) is not the absence of the record
        Deencapsulation.setField(job, "restoredOlapTables", Maps.newHashMap());
        Map<String, RestoreJob.RestoredOlapTable> empty =
                Deencapsulation.getField(writeAndRead(job), "restoredOlapTables");
        Assertions.assertNotNull(empty);
        Assertions.assertTrue(empty.isEmpty());
    }

    @Test
    public void testCancelForgetsTheRecordedObjects() {
        fixRestoredOlapTable(job, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Assertions.assertNotNull(Deencapsulation.getField(job, "restoredOlapTables"));
        Assertions.assertTrue(job.cancel().ok());
        Assertions.assertNull(Deencapsulation.getField(job, "restoredOlapTables"));
    }

    @Test
    public void testStampStateTokenKeepsPendingIndexJobCreatedAfterNormal() throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            RestoreJob racingJob = newJobWithDdlAfterNormal(false, null,
                    () -> PartitionStateToken.addPendingIndexJob(p1(), 88L));
            fixRestoredOlapTable(racingJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
            overwriteBothPartitions(racingJob);

            Status st = racingJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            Assertions.assertEquals(java.util.Collections.singleton(88L),
                    PartitionStateToken.getPendingIndexJobIds(p1()));
            Assertions.assertNull(PartitionStateToken.effective(p1()));
            Assertions.assertEquals(TOKEN_P2, PartitionStateToken.effective(p2()));
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    private RestoreJob newCleanJob(BackupJobInfo info, boolean isCleanTables, boolean isCleanPartitions,
            boolean isAtomicRestore) {
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info, false,
                new ReplicaAllocation((short) 3), 100000, -1, false, false, false, isCleanTables, isCleanPartitions,
                isAtomicRestore, false, env, 20000, null);
    }

    @Test
    public void testFinishedJournalClearsCleanFlagsSoOldAndNewFollowersKeepAliasedTable() throws Exception {
        // P1-1: New master restores test_tbl2 AS orders_new with clean_tables=true, clean_partitions=false.
        // Intermediate journals must preserve clean flags, master's in-memory job must retain its properties for
        // display, and the persisted FINISHED journal copy must serialize both clean flags as false so neither old
        // followers (ignoring rot) nor new followers re-run cleanup on replay.
        OlapTable unrelated = restoredAsAliasWithAnUnrelatedTable();
        RestoreJob masterJob = newCleanJob(jobInfo, true, false, false);
        fixRestoredOlapTable(masterJob, CatalogMocker.TEST_TBL2_NAME, tbl2);

        // Intermediate state (COMMIT) keeps the original clean_tables=true property in its serialized form.
        Deencapsulation.setField(masterJob, "state", RestoreJobState.COMMIT);
        RestoreJob commitRoundTrip = writeAndRead(masterJob);
        Assertions.assertTrue((Boolean) Deencapsulation.getField(commitRoundTrip, "isCleanTables"));
        Assertions.assertEquals("true", commitRoundTrip.properties.get(RestoreStmt.PROP_CLEAN_TABLES));
        Assertions.assertFalse((Boolean) Deencapsulation.getField(commitRoundTrip, "isCleanPartitions"));
        Assertions.assertEquals("false", commitRoundTrip.properties.get(RestoreStmt.PROP_CLEAN_PARTITIONS));

        // Master commits: drops unrelated once, keeps orders_new, and retains original properties in memory.
        Mockito.clearInvocations(catalog, editLog);
        Status st = masterJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        verifyTableDropped(unrelated, 1);
        verifyTableDropped(tbl2, 0);
        Assertions.assertTrue((Boolean) Deencapsulation.getField(masterJob, "isCleanTables"));
        Assertions.assertEquals("true", masterJob.properties.get(RestoreStmt.PROP_CLEAN_TABLES));
        Assertions.assertFalse(masterJob.getFullInfo().isEmpty());

        ArgumentCaptor<RestoreJob> loggedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
        Mockito.verify(editLog).logRestoreJob(loggedCaptor.capture());
        RestoreJob logged = loggedCaptor.getValue();
        Assertions.assertNotSame(masterJob, logged);

        // Exact EditLog wire round-trip of the FINISHED journal.
        RestoreJob newFollower = writeAndRead(logged);
        newFollower.setEnv(env);
        Assertions.assertEquals(RestoreJobState.FINISHED, newFollower.getState());
        Assertions.assertFalse((Boolean) Deencapsulation.getField(newFollower, "isCleanTables"));
        Assertions.assertFalse((Boolean) Deencapsulation.getField(newFollower, "isCleanPartitions"));
        Assertions.assertEquals("false", newFollower.properties.get(RestoreStmt.PROP_CLEAN_TABLES));
        Assertions.assertEquals("false", newFollower.properties.get(RestoreStmt.PROP_CLEAN_PARTITIONS));
        Assertions.assertNotNull(Deencapsulation.getField(newFollower, "restoredOlapTables"));

        // Simulate follower after replaying master's independent OP_DROP_TABLE for unrelated.
        db.unregisterTable(unrelated.getName());

        // Old follower ignores rot (null): replay must not drop orders_new.
        RestoreJob oldFollower = writeAndRead(logged);
        oldFollower.setEnv(env);
        Deencapsulation.setField(oldFollower, "restoredOlapTables", null);
        Mockito.clearInvocations(catalog);
        oldFollower.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertSame(tbl2, db.getTableNullable("orders_new"));
        Assertions.assertEquals(tbl2.getId(), db.getTableNullable("orders_new").getId());

        // New follower replay also performs no extra drop and preserves orders_new with the same id.
        Mockito.clearInvocations(catalog);
        newFollower.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertSame(tbl2, db.getTableNullable("orders_new"));
        Assertions.assertEquals(tbl2.getId(), db.getTableNullable("orders_new").getId());
    }

    @Test
    public void testFinishedJournalPreventsFollowerFromDroppingConcurrentLateAddedPartition() throws Exception {
        // P1-2: Non-atomic aliased restore with clean_partitions=true. After master drops p2 and releases the table
        // lock, a concurrent DDL adds p_late and logs OP_ADD_PARTITION before FINISHED is logged. Follower replays
        // OP_DROP_PARTITION(p2), then OP_ADD_PARTITION(p_late), then FINISHED: p_late must survive and p2 must only
        // have been dropped once.
        backupHasP1Only();
        restoredAsAliasWithAnUnrelatedTable();
        RestoreJob masterJob = newCleanJob(jobInfo, false, true, false);
        fixRestoredOlapTable(masterJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        overwriteBothPartitions(masterJob);

        Mockito.clearInvocations(catalog, editLog);
        Status st = masterJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        verifyCleanedP2Of(tbl2, 1);
        Assertions.assertTrue((Boolean) Deencapsulation.getField(masterJob, "isCleanPartitions"));
        Assertions.assertEquals("true", masterJob.properties.get(RestoreStmt.PROP_CLEAN_PARTITIONS));

        ArgumentCaptor<RestoreJob> loggedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
        Mockito.verify(editLog).logRestoreJob(loggedCaptor.capture());
        RestoreJob replayed = writeAndRead(loggedCaptor.getValue());
        replayed.setEnv(env);

        // Follower state before FINISHED replay: p2 dropped by independent OP_DROP_PARTITION, p_late added by
        // concurrent OP_ADD_PARTITION.
        Partition oldP2 = p2();
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        idToPartition.remove(oldP2.getId());
        nameToPartition.remove(oldP2.getName());
        Partition latePartition = new Partition(oldP2.getId() + 5000, "p_late", oldP2.getBaseIndex(),
                oldP2.getDistributionInfo());
        tbl2.addPartition(latePartition);
        forgetStamps(tbl2);

        Mockito.clearInvocations(catalog);
        replayed.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.same(tbl2),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertSame(latePartition, tbl2.getPartition("p_late"));
        Assertions.assertEquals(expectedLineage(SRC_P1_ID, SRC_P1_VERSION, masterJob.getFinishedTime()),
                p1().getRestoreLineage());
    }

    @Test
    public void testAtomicFinishedJournalClearsCleanFlagsAndPreservesMasterProperties() throws Exception {
        // Atomic restore with clean_tables=true and clean_partitions=true: master replaces staging table, drops
        // unrelated table, retains its in-memory properties, and logs FINISHED with both clean flags false so
        // follower replay replaces the table and stamps lineage without re-scanning catalog for drops.
        OlapTable unrelated = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unrelated);
        jobInfo.setAlias(CatalogMocker.TEST_TBL2_NAME, "orders_new");
        String atomicTempName = RestoreJob.tableAliasWithAtomicRestore("orders_new");

        RestoreJob atomicJob = newCleanJob(jobInfo, true, true, true);
        fixRestoredOlapTable(atomicJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        tbl2.setName(atomicTempName);
        Assertions.assertTrue(db.registerTable(tbl2));

        Mockito.clearInvocations(catalog, editLog);
        Status st = atomicJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertSame(tbl2, db.getTableNullable("orders_new"));
        verifyTableDropped(unrelated, 1);
        Assertions.assertTrue((Boolean) Deencapsulation.getField(atomicJob, "isCleanTables"));
        Assertions.assertTrue((Boolean) Deencapsulation.getField(atomicJob, "isCleanPartitions"));
        Assertions.assertEquals("true", atomicJob.properties.get(RestoreStmt.PROP_CLEAN_TABLES));
        Assertions.assertEquals("true", atomicJob.properties.get(RestoreStmt.PROP_CLEAN_PARTITIONS));

        ArgumentCaptor<RestoreJob> loggedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
        Mockito.verify(editLog).logRestoreJob(loggedCaptor.capture());
        RestoreJob replayed = writeAndRead(loggedCaptor.getValue());
        replayed.setEnv(env);
        Assertions.assertFalse((Boolean) Deencapsulation.getField(replayed, "isCleanTables"));
        Assertions.assertFalse((Boolean) Deencapsulation.getField(replayed, "isCleanPartitions"));
        Assertions.assertEquals("false", replayed.properties.get(RestoreStmt.PROP_CLEAN_TABLES));
        Assertions.assertEquals("false", replayed.properties.get(RestoreStmt.PROP_CLEAN_PARTITIONS));

        // Reset to pre-FINISHED follower state with a concurrent newly-created table late_tbl already present.
        db.unregisterTable("orders_new");
        db.unregisterTable(unrelated.getName());
        tbl2.setName(atomicTempName);
        Assertions.assertTrue(db.registerTable(tbl2));
        OlapTable lateTable = newForeignTbl2(tbl2.getId() + 300);
        lateTable.setName("late_tbl");
        Assertions.assertTrue(db.registerTable(lateTable));
        forgetStamps(tbl2);

        Mockito.clearInvocations(catalog);
        replayed.replayRun();
        Mockito.verify(catalog, Mockito.never()).dropTableWithoutCheck(Mockito.eq(db), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyBoolean());
        Mockito.verify(catalog, Mockito.never()).dropPartitionWithoutCheck(Mockito.eq(db), Mockito.any(),
                Mockito.anyString(), Mockito.anyBoolean(), Mockito.anyBoolean());
        Assertions.assertSame(tbl2, db.getTableNullable("orders_new"));
        Assertions.assertSame(lateTable, db.getTableNullable("late_tbl"));
        Assertions.assertTrue(tbl2.getRestoreSource().isSameSource(SRC_DB_ID, SRC_TBL_ID));
    }

    @Test
    public void testNonAtomicKeptTableReplacedByViewOrTableIsCaughtBeforeDownloadAndSafeOnReplay() {
        // Non-atomic restore where all partitions of tbl2 were kept by reuse (so fileMapping has no entries for tbl2),
        // and tbl2 is force-dropped and replaced by a View or another OlapTable before DOWNLOAD is logged.
        RestoreJob keptJob = newJob(jobInfo, null, false);
        fixRestoredOlapTable(keptJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(keptJob, "state", RestoreJobState.SNAPSHOTING);
        // Empty fileMapping simulates finishVerifying() having removed all kept partitions of tbl2.
        Assertions.assertTrue(keptJob.fileMapping.getMapping().isEmpty());

        // Case 1: replaced by a View with the same name -> checkIfNeedCancel catches it via rot, and
        // replayCheckAndPrepareMeta must not throw ClassCastException.
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        View replacementView = new View(tbl2.getId() + 500, CatalogMocker.TEST_TBL2_NAME, Lists.newArrayList());
        Assertions.assertTrue(db.registerTable(replacementView));

        keptJob.checkIfNeedCancel();
        Assertions.assertEquals(Status.ErrCode.NOT_FOUND, keptJob.getStatus().getErrCode());

        // Also verify replayCheckAndPrepareMeta does not crash on View (both non-atomic with rot and atomic).
        Deencapsulation.invoke(keptJob, "replayCheckAndPrepareMeta");
        RestoreJob atomicJob = newJob(jobInfo, null, true);
        Deencapsulation.invoke(atomicJob, "replayCheckAndPrepareMeta");

        // Case 2: replaced by another OlapTable (ID 200) -> checkIfNeedCancel rejects it, replayCheckAndPrepareMeta
        // does not set the replacement table to RESTORE, and non-atomic rollback does not touch it.
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        OlapTable replacementTbl = newForeignTbl2(tbl2.getId() + 600);
        Assertions.assertEquals(OlapTableState.NORMAL, replacementTbl.getState());
        Assertions.assertTrue(db.registerTable(replacementTbl));

        RestoreJob keptJob2 = newJob(jobInfo, null, false);
        fixRestoredOlapTable(keptJob2, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(keptJob2, "state", RestoreJobState.DOWNLOAD);
        keptJob2.logDownloadJournal(false);
        Assertions.assertEquals(Status.ErrCode.NOT_FOUND, keptJob2.getStatus().getErrCode());
        Mockito.verify(editLog, Mockito.never()).logRestoreJob(Mockito.any(), Mockito.any());

        Deencapsulation.invoke(keptJob2, "replayCheckAndPrepareMeta");
        Assertions.assertEquals(OlapTableState.NORMAL, replacementTbl.getState());

        // Non-atomic rollback resets only the fixed table id, leaving a replacement table in RESTORE untouched.
        replacementTbl.setState(OlapTableState.RESTORE);
        keptJob2.setTableStateToNormalAndUpdateProperties(db, false /* rollback */, false);
        Assertions.assertEquals(OlapTableState.RESTORE, replacementTbl.getState());
    }

    @Test
    public void testNonAtomicCommitKeepsTableInRestoreUntilAfterFinishedEditLog() throws Exception {
        // Non-atomic allTabletCommitted must update versions, stamp lineage/state tokens, clean extra partitions, and
        // persist the FINISHED edit log BEFORE releasing the table/partitions to NORMAL, preventing concurrent loads
        // from committing ahead of FINISHED and being rolled backwards on follower replay.
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            backupHasStateTokens();
            backupHasP1Only();
            tbl2.setState(OlapTableState.RESTORE);
            p1().setState(Partition.PartitionState.RESTORE);
            p1().updateVersionForRestore(1L);

            RestoreJob commitJob = newCleanJob(jobInfo, false, true, false);
            fixRestoredOlapTable(commitJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
            com.google.common.collect.Table<Long, Long, Long> versionInfo =
                    Deencapsulation.getField(commitJob, "restoredVersionInfo");
            versionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);

            boolean[] checkedAtLogTime = new boolean[1];
            Mockito.clearInvocations(catalog, editLog);
            Mockito.doAnswer(invocation -> {
                // At the moment FINISHED is logged: the logged copy is FINISHED, while the in-memory job is not yet
                // done and table/partition are still RESTORE; versions/lineage/token and cleanup are already done.
                RestoreJob logged = invocation.getArgument(0);
                Assertions.assertEquals(RestoreJobState.FINISHED, logged.getState());
                Assertions.assertFalse(commitJob.isDone());
                Assertions.assertEquals(OlapTableState.RESTORE, tbl2.getState());
                Assertions.assertEquals(Partition.PartitionState.RESTORE, p1().getState());
                Assertions.assertEquals(SRC_P1_VERSION, p1().getVisibleVersion());
                Assertions.assertEquals(SRC_P1_VERSION + 1, p1().getNextVersion());
                Assertions.assertNotNull(p1().getRestoreLineage());
                Assertions.assertEquals(TOKEN_P1, PartitionStateToken.effective(p1()));
                verifyCleanedP2Of(tbl2, 1);
                checkedAtLogTime[0] = true;
                return null;
            }).when(editLog).logRestoreJob(Mockito.any(RestoreJob.class));

            Status st = commitJob.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            Assertions.assertTrue(checkedAtLogTime[0]);
            // Released to NORMAL and marked FINISHED only after FINISHED is logged.
            Assertions.assertTrue(commitJob.isDone());
            Assertions.assertEquals(RestoreJobState.FINISHED, commitJob.getState());
            Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
            Assertions.assertEquals(Partition.PartitionState.NORMAL, p1().getState());

            // Replay also restores version, lineage, token, and NORMAL state cleanly.
            tbl2.setState(OlapTableState.RESTORE);
            p1().setState(Partition.PartitionState.RESTORE);
            p1().updateVersionForRestore(1L);
            forgetStamps(tbl2);
            RestoreJob replayed = persistedFinishedJobOf(commitJob, true);
            com.google.common.collect.Table<Long, Long, Long> replayVersionInfo =
                    Deencapsulation.getField(replayed, "restoredVersionInfo");
            replayVersionInfo.put(tbl2.getId(), p1().getId(), SRC_P1_VERSION);
            replayed.replayRun();
            Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
            Assertions.assertEquals(Partition.PartitionState.NORMAL, p1().getState());
            Assertions.assertEquals(SRC_P1_VERSION, p1().getVisibleVersion());
            Assertions.assertEquals(TOKEN_P1, PartitionStateToken.effective(p1()));
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testAllReplicasCreatedRejectsTableReplacedByViewWithoutClassCastException() {
        // During CREATING, if a table with a newly restored partition is force-dropped and replaced by a View of the
        // same name, allReplicasCreated() must fail with NOT_FOUND rather than throwing ClassCastException.
        Partition newPart = new Partition(p2().getId() + 9000, "p_new", p2().getBaseIndex(),
                p2().getDistributionInfo());
        RestoreJob creatingJob = newJob(jobInfo, null, false);
        Map<String, RestoreJob.RestoredOlapTable> recorded = Maps.newHashMap();
        RestoreJob.RestoredOlapTable rot = new RestoreJob.RestoredOlapTable(tbl2.getId());
        rot.getPartitionIds().put(newPart.getName(), newPart.getId());
        recorded.put(CatalogMocker.TEST_TBL2_NAME, rot);
        Deencapsulation.setField(creatingJob, "restoredOlapTables", recorded);
        creatingJob.restoredPartitions.add(Pair.of(tbl2.getName(), newPart));
        Deencapsulation.setField(creatingJob, "state", RestoreJobState.CREATING);

        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        View replacementView = new View(tbl2.getId() + 700, CatalogMocker.TEST_TBL2_NAME, Lists.newArrayList());
        Assertions.assertTrue(db.registerTable(replacementView));

        creatingJob.allReplicasCreated();
        Assertions.assertEquals(Status.ErrCode.NOT_FOUND, creatingJob.getStatus().getErrCode());
        Assertions.assertEquals(RestoreJobState.CREATING, creatingJob.getState());
    }

    private static Frontend makeFrontend(FrontendNodeType role, String name, String host, int editLogPort,
            boolean alive, int capability) {
        Frontend fe = new Frontend(role, name, host, editLogPort);
        Deencapsulation.setField(fe, "isAlive", alive);
        Deencapsulation.setField(fe, "restoreReuseCapability", capability);
        return fe;
    }

    @Test
    public void testMixedVersionCancelProtectsLoggedTablesHoldsDbWriteLockAndAlwaysCleansById()
            throws Exception {
        // Item 1 (P1): Never fall back to name-based cancel deletion for jobs prepared with rot (even if an FE is
        // old or offline). Instead:
        // 1) Active DOWNLOAD/COMMIT jobs expose loggedRestoredTableIds (rebuilt on failover in gsonPostProcess),
        //    so BackupHandler#isTableProtectedByMixedVersionRestore blocks dropping those tables while an old/dead FE
        //    exists (and allows dropping unrelated tables or once all other FEs report capability >= 5).
        // 2) cancelInternal holds db.writeLock() across cleanMetaObjects(false) and logging CANCELLED so no
        //    concurrent CREATE/RENAME/ADD PARTITION can be logged between master cleanup and CANCELLED.
        // 3) Master and new followers always clean strictly by id, never touching a business replacement table.
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
        Mockito.when(env.getResourceMgr()).thenReturn(Mockito.mock(ResourceMgr.class));
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));

        Frontend selfFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_self", "127.0.0.1", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Frontend oldFollowerFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_old", "127.0.0.2", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        Frontend newFollowerFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_new", "127.0.0.3", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, oldFollowerFe, newFollowerFe));

        OlapTable restoredNewTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        long restoredTblId = tbl2.getId() + 50;
        Deencapsulation.setField(restoredNewTbl, "id", restoredTblId);
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(restoredNewTbl));

        OlapTable unrelatedTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(unrelatedTbl);

        RestoreJob master = newJob(selfBackupJobInfo(V2), null, false);
        master.restoredTbls.add(restoredNewTbl);
        fixRestoredOlapTable(master, CatalogMocker.TEST_TBL2_NAME, restoredNewTbl);
        Deencapsulation.setField(master, "state", RestoreJobState.DOWNLOAD);
        master.refreshLoggedRestoredTableIds();

        // Load the handler image as Env.loadBackupHandler does. DDL can run before the scheduler binds each job.
        BackupHandler original = new BackupHandler(env);
        Deencapsulation.invoke(original, "addBackupOrRestoreJob", db.getId(), master);
        ByteArrayOutputStream image = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(image)) {
            original.write(out);
        }
        BackupHandler handler = new BackupHandler();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(image.toByteArray()))) {
            handler.readFields(in);
        }
        handler.setEnv(env);
        RestoreJob failoverMaster = (RestoreJob) handler.getJob(db.getId());
        Assertions.assertTrue(handler.isTableProtectedByMixedVersionRestore(db.getId(), restoredTblId));
        Assertions.assertFalse(handler.isTableProtectedByMixedVersionRestore(db.getId(), unrelatedTbl.getId()));

        // Also check dead observer and an intermediate cap-4 FE (PR #190 without cancel-by-id) both keep protection
        // active, while all alive cap >= 5 FEs (even with stale self entry) lift the mixed-version DDL restriction.
        Frontend deadObserverFe = makeFrontend(FrontendNodeType.OBSERVER, "fe_obs", "127.0.0.4", 9010, false,
                RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, newFollowerFe, deadObserverFe));
        Assertions.assertTrue(handler.isTableProtectedByMixedVersionRestore(db.getId(), restoredTblId));

        Frontend cap4IntermediateFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_cap4", "127.0.0.5", 9010, true, 4);
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, newFollowerFe, cap4IntermediateFe));
        Assertions.assertTrue(handler.isTableProtectedByMixedVersionRestore(db.getId(), restoredTblId));

        Frontend staleSelfFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_self", "127.0.0.1", 9010, false, 0);
        Frontend aliveObserverFe = makeFrontend(FrontendNodeType.OBSERVER, "fe_obs", "127.0.0.4", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(staleSelfFe, newFollowerFe,
                aliveObserverFe));
        Assertions.assertFalse(handler.isTableProtectedByMixedVersionRestore(db.getId(), restoredTblId));

        // Switch back to mixed-version cluster and verify cancel holds db.writeLock() across cleanMetaObjects and
        // editLog.logRestoreJob(CANCELLED), and clears protection afterwards.
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, oldFollowerFe, newFollowerFe));
        boolean[] dbWriteLockedAtLog = new boolean[1];
        Mockito.doAnswer(inv -> {
            dbWriteLockedAtLog[0] = db.isWriteLockHeldByCurrentThread();
            return null;
        }).when(editLog).logRestoreJob(Mockito.any(RestoreJob.class));
        try {
            Assertions.assertTrue(failoverMaster.cancel().ok());
            Assertions.assertTrue(dbWriteLockedAtLog[0],
                    "db.writeLock must remain held until CANCELLED journal is logged");
            Assertions.assertFalse(db.isWriteLockHeldByCurrentThread());
            Assertions.assertNull(db.getTableNullable(restoredTblId));
            Assertions.assertFalse(handler.isTableProtectedByMixedVersionRestore(db.getId(), restoredTblId));
        } finally {
            Mockito.reset(editLog);
        }

        // Even if all FEs are upgraded with an Observer offline, or an old Follower is present, cancel MUST strictly
        // delete by id and keep both a replacement table and a replacement partition under the same name intact.
        OlapTable foreign = newForeignTbl2(tbl2.getId() + 200);
        Assertions.assertTrue(db.registerTable(foreign));
        Partition foreignPart = foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
        Assertions.assertNotNull(foreignPart);
        long foreignPartId = foreignPart.getId();
        long foreignPartVersion = foreignPart.getVisibleVersion();

        for (List<Frontend> cluster : Lists.newArrayList(
                Lists.newArrayList(selfFe, newFollowerFe, deadObserverFe),
                Lists.newArrayList(selfFe, oldFollowerFe, newFollowerFe),
                Lists.newArrayList(selfFe, cap4IntermediateFe, newFollowerFe))) {
            Mockito.when(env.getFrontends(null)).thenReturn(cluster);
            // Table replacement under same name survives cancel.
            RestoreJob tblCancelJob = newJob(selfBackupJobInfo(V2), null, false);
            tblCancelJob.restoredTbls.add(restoredNewTbl);
            fixRestoredOlapTable(tblCancelJob, CatalogMocker.TEST_TBL2_NAME, restoredNewTbl);
            Deencapsulation.setField(tblCancelJob, "state", RestoreJobState.DOWNLOAD);
            Assertions.assertTrue(tblCancelJob.cancel().ok());
            Assertions.assertSame(foreign, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
            Assertions.assertSame(foreign, db.getTableNullable(foreign.getId()));

            // Same-name replacement partition (with different partition id) survives cancel.
            Partition originalRestoredPart = p2();
            long originalRestoredPartId = foreignPartId + 777;
            Partition copiedPart = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(originalRestoredPart),
                    Partition.class);
            Deencapsulation.setField(copiedPart, "id", originalRestoredPartId);
            RestoreJob partCancelJob = newJob(selfBackupJobInfo(V2), null, false);
            partCancelJob.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, copiedPart));
            RestoreJob.RestoredOlapTable fixedForPart = new RestoreJob.RestoredOlapTable(foreign.getId());
            fixedForPart.getPartitionIds().put(copiedPart.getName(), originalRestoredPartId);
            Map<String, RestoreJob.RestoredOlapTable> partRotMap = Maps.newHashMap();
            partRotMap.put(CatalogMocker.TEST_TBL2_NAME, fixedForPart);
            Deencapsulation.setField(partCancelJob, "restoredOlapTables", partRotMap);
            Deencapsulation.setField(partCancelJob, "state", RestoreJobState.DOWNLOAD);
            Assertions.assertTrue(partCancelJob.cancel().ok());
            Partition survivingPart = foreign.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
            Assertions.assertNotNull(survivingPart);
            Assertions.assertEquals(foreignPartId, survivingPart.getId());
            Assertions.assertEquals(foreignPartVersion, survivingPart.getVisibleVersion());
        }

        // Restored partitions on an existing table survive full Gson serialization + BackupHandler.replayAddJob
        // failover (without any manual refreshLoggedRestoredTableIds call) and remain protected in mixed-version
        // clusters.
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, oldFollowerFe, newFollowerFe));
        RestoreJob pendingPartJob = newJob(selfBackupJobInfo(V2), null, false);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), pendingPartJob);

        RestoreJob partJob = newJob(selfBackupJobInfo(V2), null, false);
        partJob.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL2_NAME, p2()));
        fixRestoredOlapTable(partJob, CatalogMocker.TEST_TBL2_NAME, tbl2);
        Deencapsulation.setField(partJob, "state", RestoreJobState.COMMIT);

        RestoreJob replayedPartJob = writeAndRead(partJob);
        replayedPartJob.setEnv(env);
        handler.replayAddJob(replayedPartJob);
        Assertions.assertTrue(handler.isTableProtectedByMixedVersionRestore(db.getId(), tbl2.getId()));
    }

    @Test
    public void testCancelKeepsPartitionDdlBlockedUntilCancelledJournal() throws Exception {
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
        Mockito.when(env.getResourceMgr()).thenReturn(Mockito.mock(ResourceMgr.class));
        Partition business = p1();
        Partition restored = p2();
        tbl2.setState(OlapTableState.RESTORE);
        job.restoredPartitions.add(Pair.of(tbl2.getName(), restored));
        fixRestoredOlapTable(job, tbl2.getName(), tbl2);
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOAD);
        RestoreJob legacy = writeAndRead(job);
        legacy.setEnv(env);
        // Older followers only have the partition name when replaying cancellation.
        Deencapsulation.setField(legacy, "restoredOlapTables", null);

        Mockito.doAnswer(invocation -> {
            RestoreJob logged = invocation.getArgument(0);
            Assertions.assertTrue(logged.isCancelled());
            Assertions.assertNull(Deencapsulation.getField(logged, "restoredOlapTables"));
            Assertions.assertNull(tbl2.getPartition(restored.getId()));
            // DROP PARTITION FORCE and RENAME PARTITION both use this check under the table lock.
            CompletableFuture.runAsync(() -> {
                tbl2.writeLock();
                try {
                    Assertions.assertThrows(DdlException.class, tbl2::checkNormalStateForAlter);
                } finally {
                    tbl2.writeUnlock();
                }
            }).get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(job.isDone());
            return null;
        }).when(editLog).logRestoreJob(Mockito.any(RestoreJob.class));

        Assertions.assertTrue(job.cancel().ok());
        Mockito.verify(editLog).logRestoreJob(Mockito.any(RestoreJob.class));
        Assertions.assertTrue(job.isCancelled());
        tbl2.checkNormalStateForAlter();
        Assertions.assertSame(business, tbl2.getPartition(business.getName()));
        Assertions.assertNull(tbl2.getPartition(restored.getName()));

        tbl2.addPartition(restored);
        tbl2.setState(OlapTableState.RESTORE);
        legacy.replayCancel();
        tbl2.checkNormalStateForAlter();
        Assertions.assertSame(business, tbl2.getPartition(business.getName()));
        Assertions.assertSame(business, tbl2.getPartition(business.getId()));
        Assertions.assertNull(tbl2.getPartition(restored.getName()));
        Assertions.assertNull(tbl2.getPartition(restored.getId()));
    }

    @Test
    public void testMixedVersionRestoreBlocksDropRenameAndReplaceTableDdl() throws Exception {
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
        Frontend selfFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_self", "127.0.0.1", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Frontend oldFollowerFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_old", "127.0.0.2", 9010, true,
                RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, oldFollowerFe));

        OlapTable restoredOlapTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        long restoredOlapId = tbl2.getId() + 70;
        Deencapsulation.setField(restoredOlapTbl, "id", restoredOlapId);
        restoredOlapTbl.setState(OlapTableState.RESTORE);
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertTrue(db.registerTable(restoredOlapTbl));

        OlapTable normalTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertNotNull(normalTbl);
        normalTbl.setState(OlapTableState.NORMAL);

        View restoredView = new View(tbl2.getId() + 71, "restored_view", Lists.newArrayList());
        Assertions.assertTrue(db.registerTable(restoredView));

        RestoreJob activeJob = newJob(selfBackupJobInfo(V2), null, false);
        activeJob.restoredTbls.add(restoredOlapTbl);
        activeJob.restoredTbls.add(restoredView);
        fixRestoredOlapTable(activeJob, CatalogMocker.TEST_TBL2_NAME, restoredOlapTbl);
        Deencapsulation.setField(activeJob, "state", RestoreJobState.DOWNLOAD);
        activeJob.refreshLoggedRestoredTableIds();

        BackupHandler handler = new BackupHandler(env);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), activeJob);
        Mockito.when(env.getBackupHandler()).thenReturn(handler);

        // 1) InternalCatalog.dropTable(..., force=true) blocks DROP TABLE FORCE and DROP VIEW on restored objects.
        Mockito.when(catalog.getDbOrDdlException(db.getFullName())).thenReturn(db);
        Mockito.doCallRealMethod().when(catalog).dropTable(Mockito.anyString(), Mockito.anyString(),
                Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyBoolean(),
                Mockito.anyBoolean());
        DdlException dropTableEx = Assertions.assertThrows(DdlException.class, () -> catalog.dropTable(
                db.getFullName(), restoredOlapTbl.getName(), false, false, false, false, true));
        Assertions.assertTrue(dropTableEx.getMessage().contains("cannot be dropped"), dropTableEx.getMessage());

        DdlException dropViewEx = Assertions.assertThrows(DdlException.class, () -> catalog.dropTable(
                db.getFullName(), restoredView.getName(), true, false, false, false, true));
        Assertions.assertTrue(dropViewEx.getMessage().contains("cannot be dropped"), dropViewEx.getMessage());

        // 2) Env.renameTable blocks renaming a restored View (which has no OlapTableState.RESTORE guard).
        Mockito.doCallRealMethod().when(env).renameTable(Mockito.any(Database.class), Mockito.any(Table.class),
                Mockito.anyString());
        DdlException renameViewEx = Assertions.assertThrows(DdlException.class,
                () -> env.renameTable(db, restoredView, "restored_view_renamed"));
        Assertions.assertTrue(renameViewEx.getMessage().contains("cannot be renamed"), renameViewEx.getMessage());

        // 3) Alter.processReplaceTable blocks swapping a NORMAL table with a restored OLAP table.
        Alter alter = new Alter();
        DdlException replaceEx = Assertions.assertThrows(DdlException.class,
                () -> alter.processReplaceTable(db, normalTbl, restoredOlapTbl.getName(), true));
        Assertions.assertTrue(replaceEx.getMessage().contains("cannot be replaced"), replaceEx.getMessage());

        // Both restored objects stay intact in db under their original ids and names.
        Assertions.assertSame(restoredOlapTbl, db.getTableNullable(restoredOlapTbl.getName()));
        Assertions.assertSame(restoredView, db.getTableNullable(restoredView.getName()));
        Assertions.assertSame(normalTbl, db.getTableNullable(normalTbl.getName()));
    }

    @Test
    public void testMixedVersionAliasedUnpartitionedRestoreSkipsLineageAndTokenConsistently() throws Exception {
        // Item 5 (P2): When an unpartitioned table (test_tbl) is restored as an alias (orders_new), its sole
        // partition is renamed to orders_new. Older followers (cap < 4) look up the partition by original backup
        // name "test_tbl" and skip stamping lineage/token. In a mixed-version cluster, master sets
        // skipAliasedUnpartitionedLineage=true so master, old follower, and new follower all stay identical;
        // once all other FEs are upgraded (cap >= 4), all nodes stamp lineage and state token normally.
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            OlapTable unpartTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
            Assertions.assertNotNull(unpartTbl);
            long solePartId = CatalogMocker.TEST_SINGLE_PARTITION_ID;
            Partition solePart = unpartTbl.getPartition(solePartId);
            solePart.updateVersionForRestore(SRC_P1_VERSION);

            BackupJobInfo unpartJobInfo = new BackupJobInfo();
            unpartJobInfo.name = "snapshot_unpart_alias";
            unpartJobInfo.backupTime = BACKUP_TIME;
            unpartJobInfo.dbId = SRC_DB_ID;
            unpartJobInfo.dbName = "src_db";
            unpartJobInfo.success = true;
            BackupOlapTableInfo unpartTblInfo = new BackupOlapTableInfo();
            unpartTblInfo.id = SRC_TBL_ID + 1;
            BackupPartitionInfo bp = partInfo(SRC_P1_ID, SRC_P1_VERSION);
            bp.stateToken = TOKEN_P1;
            unpartTblInfo.partitions.put(CatalogMocker.TEST_SINGLE_PARTITION_NAME, bp);
            unpartJobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, unpartTblInfo);
            unpartJobInfo.setAlias(CatalogMocker.TEST_TBL_NAME, "orders_new");

            db.unregisterTable(CatalogMocker.TEST_TBL_NAME);
            unpartTbl.setName("orders_new");
            Assertions.assertTrue(db.registerTable(unpartTbl));

            Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
            Frontend selfFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_self", "127.0.0.1", 9010, true,
                    RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
            Frontend oldFollowerFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_old", "127.0.0.2", 9010, true,
                    RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
            Frontend newFollowerFe = makeFrontend(FrontendNodeType.FOLLOWER, "fe_new", "127.0.0.3", 9010, true,
                    RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);

            // Record rot keyed by backup partition name ("test_tbl") -> solePartId, matching checkAndPrepareMeta().
            Map<String, RestoreJob.RestoredOlapTable> recorded = Maps.newHashMap();
            RestoreJob.RestoredOlapTable rot = new RestoreJob.RestoredOlapTable(unpartTbl.getId());
            rot.getPartitionIds().put(CatalogMocker.TEST_SINGLE_PARTITION_NAME, solePartId);
            recorded.put(CatalogMocker.TEST_TBL_NAME, rot);

            // Mixed-version cluster: master, new follower, and old follower all skip stamping the renamed sole part.
            Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, oldFollowerFe, newFollowerFe));
            RestoreJob mixedJob = newJob(unpartJobInfo, null, false);
            Deencapsulation.setField(mixedJob, "restoredOlapTables", recorded);
            ((com.google.common.collect.Table<Long, Long, Long>) Deencapsulation.getField(
                    mixedJob, "restoredVersionInfo")).put(unpartTbl.getId(), solePartId, SRC_P1_VERSION);
            forgetStamps(unpartTbl);

            Mockito.clearInvocations(editLog);
            Assertions.assertTrue(mixedJob.allTabletCommitted(false /* not replay */).ok());
            Assertions.assertTrue((Boolean) Deencapsulation.getField(mixedJob, "skipAliasedUnpartitionedLineage"));
            Assertions.assertNull(solePart.getRestoreLineage());
            Assertions.assertNull(PartitionStateToken.effective(solePart));

            ArgumentCaptor<RestoreJob> finishedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
            Mockito.verify(editLog).logRestoreJob(finishedCaptor.capture());
            RestoreJob newFollowerReplayed = writeAndRead(finishedCaptor.getValue());
            newFollowerReplayed.setEnv(env);
            newFollowerReplayed.replayRun();
            Assertions.assertNull(solePart.getRestoreLineage());
            Assertions.assertNull(PartitionStateToken.effective(solePart));

            RestoreJob oldFollowerReplayed = writeAndRead(finishedCaptor.getValue());
            oldFollowerReplayed.setEnv(env);
            Deencapsulation.setField(oldFollowerReplayed, "restoredOlapTables", null);
            Deencapsulation.setField(oldFollowerReplayed, "skipAliasedUnpartitionedLineage", false);
            oldFollowerReplayed.replayRun();
            Assertions.assertNull(solePart.getRestoreLineage());
            Assertions.assertNull(PartitionStateToken.effective(solePart));

            // All-upgraded cluster: master and follower both stamp lineage and state token on the aliased sole part.
            Mockito.when(env.getFrontends(null)).thenReturn(Lists.newArrayList(selfFe, newFollowerFe));
            RestoreJob upgradedJob = newJob(unpartJobInfo, null, false);
            Deencapsulation.setField(upgradedJob, "restoredOlapTables", recorded);
            ((com.google.common.collect.Table<Long, Long, Long>) Deencapsulation.getField(
                    upgradedJob, "restoredVersionInfo")).put(unpartTbl.getId(), solePartId, SRC_P1_VERSION);
            forgetStamps(unpartTbl);

            Mockito.clearInvocations(editLog);
            Assertions.assertTrue(upgradedJob.allTabletCommitted(false /* not replay */).ok());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(upgradedJob, "skipAliasedUnpartitionedLineage"));
            Assertions.assertNotNull(solePart.getRestoreLineage());
            Assertions.assertEquals(TOKEN_P1, PartitionStateToken.effective(solePart));

            ArgumentCaptor<RestoreJob> upgradedCaptor = ArgumentCaptor.forClass(RestoreJob.class);
            Mockito.verify(editLog).logRestoreJob(upgradedCaptor.capture());
            forgetStamps(unpartTbl);
            RestoreJob upgradedFollower = writeAndRead(upgradedCaptor.getValue());
            upgradedFollower.setEnv(env);
            upgradedFollower.replayRun();
            Assertions.assertNotNull(solePart.getRestoreLineage());
            Assertions.assertEquals(TOKEN_P1, PartitionStateToken.effective(solePart));
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testAtomicCommitBlocksConcurrentRenameUntilAfterFinishedEditLogAndChecksReplayStatus()
            throws Exception {
        // Atomic restore sets the swapped-in table to NORMAL for query availability, but must keep
        // inAtomicRestore set until FINISHED is durable in the edit log so concurrent DDLs (such as
        // ALTER TABLE ... RENAME) cannot log ahead of FINISHED and break follower replay.
        String originName = CatalogMocker.TEST_TBL2_NAME;
        String aliasName = RestoreJob.tableAliasWithAtomicRestore(originName);

        // Origin table (30302) + staging table (30002) in RESTORE state.
        OlapTable originTbl = tbl2;
        originTbl.setInAtomicRestore();
        OlapTable stagingTbl = originTbl.selectiveCopy(null, IndexExtState.VISIBLE, true);
        long stagingId = originTbl.getId() - 300;
        Deencapsulation.setField(stagingTbl, "id", stagingId);
        stagingTbl.checkAndSetName(aliasName, false);
        stagingTbl.setState(OlapTableState.RESTORE);
        Assertions.assertTrue(db.registerTable(stagingTbl));

        RestoreJob atomicJob = newJob(jobInfo, null, true);
        fixRestoredOlapTable(atomicJob, originName, stagingTbl);

        Deencapsulation.setField(env, "editLog", editLog);
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));
        Mockito.when(env.getResourceMgr()).thenReturn(Mockito.mock(ResourceMgr.class));
        mockedEnvStatic.when(Env::isStoredTableNamesLowerCase).thenReturn(false);
        Mockito.doCallRealMethod().when(env).renameTable(Mockito.any(), Mockito.any(), Mockito.anyString());
        Mockito.doCallRealMethod().when(env).replayRenameTable(Mockito.any());

        boolean[] checkedAtLogTime = new boolean[1];
        RestoreJob[] persistedFinished = new RestoreJob[1];
        Mockito.clearInvocations(editLog);
        Mockito.doAnswer(invocation -> {
            RestoreJob logged = invocation.getArgument(0);
            Assertions.assertEquals(RestoreJobState.FINISHED, logged.getState());
            Assertions.assertFalse(atomicJob.isDone());
            // Swapped-in table is already NORMAL for queries, yet still marked inAtomicRestore so DDL is blocked.
            Table current = db.getTableNullable(originName);
            Assertions.assertSame(stagingTbl, current);
            Assertions.assertEquals(OlapTableState.NORMAL, stagingTbl.getState());
            Assertions.assertTrue(stagingTbl.isInAtomicRestore());

            DdlException ex = Assertions.assertThrows(DdlException.class,
                    () -> env.renameTable(db, stagingTbl, "renamed"));
            Assertions.assertTrue(ex.getMessage().contains("atomic restore"), ex.getMessage());
            Mockito.verify(editLog, Mockito.never()).logTableRename(Mockito.any());

            persistedFinished[0] = writeAndRead(logged);
            checkedAtLogTime[0] = true;
            return null;
        }).when(editLog).logRestoreJob(Mockito.any(RestoreJob.class));

        Status st = atomicJob.allTabletCommitted(false /* not replay */);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertTrue(checkedAtLogTime[0]);
        Assertions.assertTrue(atomicJob.isDone());
        Assertions.assertEquals(RestoreJobState.FINISHED, atomicJob.getState());
        Assertions.assertEquals(OlapTableState.NORMAL, stagingTbl.getState());
        Assertions.assertFalse(stagingTbl.isInAtomicRestore());

        // Once FINISHED is durable and inAtomicRestore is cleared, RENAME succeeds and logs after FINISHED.
        ArgumentCaptor<TableInfo> renameCaptor = ArgumentCaptor.forClass(TableInfo.class);
        env.renameTable(db, stagingTbl, "renamed");
        Mockito.verify(editLog).logTableRename(renameCaptor.capture());
        Assertions.assertSame(stagingTbl, db.getTableNullable("renamed"));
        Assertions.assertNull(db.getTableNullable(originName));

        // Follower replays FINISHED then RENAME: reaches identical metadata state as master.
        Database followerDb = CatalogMocker.mockDb();
        OlapTable followerOrigin = (OlapTable) followerDb.getTableNullable(CatalogMocker.TEST_TBL2_ID);
        followerOrigin.setInAtomicRestore();
        OlapTable followerStaging = followerOrigin.selectiveCopy(null, IndexExtState.VISIBLE, true);
        Deencapsulation.setField(followerStaging, "id", stagingId);
        followerStaging.checkAndSetName(aliasName, false);
        followerStaging.setState(OlapTableState.RESTORE);
        Assertions.assertTrue(followerDb.registerTable(followerStaging));
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(followerDb);
        Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(followerDb);

        RestoreJob followerJob = persistedFinished[0];
        followerJob.setEnv(env);
        followerJob.replayRun();
        Assertions.assertTrue(followerJob.getStatus().ok(), followerJob.getStatus().toString());
        Assertions.assertNull(followerDb.getTableNullable(followerOrigin.getId()));
        Assertions.assertSame(followerStaging, followerDb.getTableNullable(originName));
        Assertions.assertEquals(OlapTableState.NORMAL, followerStaging.getState());
        Assertions.assertFalse(followerStaging.isInAtomicRestore());

        env.replayRenameTable(renameCaptor.getValue());
        Assertions.assertNull(followerDb.getTableNullable(originName));
        Assertions.assertSame(followerStaging, followerDb.getTableNullable("renamed"));
        Assertions.assertEquals(OlapTableState.NORMAL, followerStaging.getState());

        // Defense in depth: if replayWaitingAllTabletsCommitted fails (e.g. staging table missing on replay),
        // it must record the failure status instead of silently leaving Status.OK.
        Database brokenFollowerDb = CatalogMocker.mockDb();
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(brokenFollowerDb);
        RestoreJob brokenReplay = writeAndRead(followerJob);
        brokenReplay.setEnv(env);
        brokenReplay.replayRun();
        Assertions.assertFalse(brokenReplay.getStatus().ok());
        Assertions.assertEquals(ErrCode.COMMON_ERROR, brokenReplay.getStatus().getErrCode());
    }
}
