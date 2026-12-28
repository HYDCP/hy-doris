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

import org.apache.doris.alter.SchemaChangeHandler;
import org.apache.doris.analysis.IndexDef.IndexType;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.backup.RestoreReuseJudge.CheckLevel;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.RestoreLineage;
import org.apache.doris.catalog.RestoreSource;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentBoundedBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.task.DownloadTask;
import org.apache.doris.task.ReleaseSnapshotTask;
import org.apache.doris.task.RestoreDigestTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.thrift.TDownloadStats;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TLogicalDigest;
import org.apache.doris.thrift.TRemoteTabletSnapshot;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Partition level reuse of restore: the candidate conditions, the check levels, the VERIFYING state, the partitions
 * that keep their local data, persistence and the recheck before commit.
 */
public class RestoreReuseTest {
    private static final long V1 = 10;
    private static final long BACKUP_TIME = 1700000000000L;
    private static final long RESTORE_TIME = 1800000000000L;
    private static final long COMMIT_SEQ = 500;
    private static final String ROOT_P1 = "aa11";
    private static final String ROOT_P2 = "bb22";
    private static final String SIG = "sig-1";
    // The algorithm version of the digests the tests make (the backup, the reports of the backends): 1 is the one of
    // the duplicate and the merge-on-read tables, a merge-on-write table needs 2. Set back to 1 by setUp.
    private static int digestAlgo = 1;
    // the cluster id of the source of the backup, and the one of this cluster
    private static final long SRC_CLUSTER = 777;
    private static final long LOCAL_CLUSTER = 555;

    private final Env env = Mockito.mock(Env.class);
    private final InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
    private final EditLog editLog = Mockito.mock(EditLog.class);
    // tells the inverted index jobs that are not done: none, see unfinishedIndexJobOn
    private final SchemaChangeHandler schemaChangeHandler = Mockito.mock(SchemaChangeHandler.class);
    private final SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
    private MockedStatic<Env> mockedEnvStatic;
    private MockedStatic<AgentTaskExecutor> mockedExecutor;
    // the tasks submitted to the backends
    private final List<AgentTask> submitted = Lists.newArrayList();

    private Database db;
    private OlapTable tbl2;

    private boolean origEnable;
    private boolean origIncremental;
    private boolean origAtomic;
    private String origLevel;
    private double origRatio;
    private long origMinBytes;
    private boolean origForceFull;
    private int origTimeout;
    private boolean origUnverified;
    private boolean origHidden;
    private boolean origMow;
    private boolean origRequireCapability;

    @BeforeEach
    public void setUp() throws Exception {
        origEnable = Config.enable_restore_partition_reuse;
        origIncremental = Config.enable_restore_incremental_append;
        origAtomic = Config.enable_restore_atomic_reuse;
        origRequireCapability = Config.restore_reuse_require_capability;
        origLevel = Config.restore_reuse_default_check_level;
        origRatio = Config.restore_reuse_sample_ratio;
        origMinBytes = Config.restore_reuse_min_partition_bytes;
        origTimeout = Config.restore_digest_timeout_s;
        origForceFull = Config.restore_reuse_force_full_for_relation;
        origUnverified = Config.restore_reuse_allow_unverified_keep;
        origHidden = Config.restore_reuse_allow_hidden_state_models;
        origMow = Config.restore_reuse_mow;
        digestAlgo = 1;
        Config.enable_restore_partition_reuse = true;
        Config.restore_reuse_default_check_level = "full";
        // The tests of the mechanics (the sample, the level off, the unique tables) run with the narrowing lifted,
        // the tests of the narrowing set the configs back.
        Config.restore_reuse_allow_unverified_keep = true;
        Config.restore_reuse_allow_hidden_state_models = true;
        Config.restore_reuse_mow = true;
        Config.restore_reuse_min_partition_bytes = 100;

        db = CatalogMocker.mockDb();
        tbl2 = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_ID);
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);

        mockedEnvStatic = Mockito.mockStatic(Env.class);
        mockedEnvStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeConstants.meta_version);
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(schemaChangeHandler);
        Mockito.when(env.getClusterId()).thenReturn((int) LOCAL_CLUSTER);
        Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(db);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalog(Mockito.anyString())).thenReturn(catalog);
        AtomicLong nextId = new AtomicLong(90000);
        Mockito.when(env.getNextId()).thenAnswer(inv -> nextId.getAndIncrement());
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.isAlive()).thenReturn(true);
        Mockito.when(backend.getRestoreReuseCapability()).thenReturn(RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Mockito.when(systemInfo.getBackend(Mockito.anyLong())).thenReturn(backend);
        Mockito.when(systemInfo.getAllClusterBackendsNoException()).thenReturn(ImmutableMap.of());
        Mockito.when(systemInfo.checkExceedDiskCapacityLimit(Mockito.any(), Mockito.anyBoolean()))
                .thenReturn(org.apache.doris.common.Status.OK);

        // the new replicas of the staging table of an atomic restore, they are bound to the local ones
        Mockito.when(systemInfo.selectBackendIdsForReplicaCreation(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyBoolean())).thenAnswer(inv -> {
                    Map<Tag, List<Long>> beIds = Maps.newHashMap();
                    beIds.put(Tag.DEFAULT_BACKEND_TAG, Lists.newArrayList(CatalogMocker.BACKEND1_ID,
                            CatalogMocker.BACKEND2_ID, CatalogMocker.BACKEND3_ID));
                    return Pair.of(beIds, TStorageMedium.HDD);
                });
        mockedEnvStatic.when(Env::getCurrentInvertedIndex).thenReturn(Mockito.mock(TabletInvertedIndex.class));

        mockedExecutor = Mockito.mockStatic(AgentTaskExecutor.class);
        mockedExecutor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)))
                .thenAnswer(inv -> {
                    submitted.addAll(((AgentBatchTask) inv.getArgument(0)).getAllTasks());
                    return null;
                });

        // CatalogMocker does not set the range of p2, the restore job compares it with the backup meta.
        PartitionInfo partitionInfo = tbl2.getPartitionInfo();
        if (partitionInfo.getItem(CatalogMocker.TEST_PARTITION2_ID) == null) {
            partitionInfo.setItem(CatalogMocker.TEST_PARTITION2_ID, false,
                    partitionInfo.getItem(CatalogMocker.TEST_PARTITION1_ID));
        }
        // p1 and p2 were restored from the backup at V1, are not written since then, and have a size.
        BackupJobInfo infoV1 = selfBackupJobInfo();
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            part.updateVersionForRestore(V1);
            part.setRestoreLineage(lineage(infoV1, part));
            for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        replica.updateVersionForRestore(V1);
                        replica.setDataSize(1000);
                    }
                }
            }
        }
    }

    @AfterEach
    public void tearDown() {
        Config.enable_restore_partition_reuse = origEnable;
        Config.enable_restore_incremental_append = origIncremental;
        Config.enable_restore_atomic_reuse = origAtomic;
        Config.restore_reuse_default_check_level = origLevel;
        Config.restore_reuse_sample_ratio = origRatio;
        Config.restore_reuse_min_partition_bytes = origMinBytes;
        Config.restore_digest_timeout_s = origTimeout;
        Config.restore_reuse_force_full_for_relation = origForceFull;
        Config.restore_reuse_allow_unverified_keep = origUnverified;
        Config.restore_reuse_allow_hidden_state_models = origHidden;
        Config.restore_reuse_mow = origMow;
        Config.restore_reuse_require_capability = origRequireCapability;
        digestAlgo = 1;
        if (mockedExecutor != null) {
            mockedExecutor.close();
        }
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    private Partition p1() {
        return tbl2.getPartition(CatalogMocker.TEST_PARTITION1_NAME);
    }

    private Partition p2() {
        return tbl2.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
    }

    // the number of replicas of all tablets of all visible indexes of the partition (one task for each)
    private static int replicasOf(Partition part) {
        int num = 0;
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                num += tablet.getReplicas().size();
            }
        }
        return num;
    }

    private static long tabletOf(Partition part) {
        return part.getBaseIndex().getTablets().get(0).getId();
    }

    private static String rootOf(Partition part) {
        return part.getName().equals(CatalogMocker.TEST_PARTITION1_NAME) ? ROOT_P1 : ROOT_P2;
    }

    // A backup of test_tbl2 taken in this cluster at V1 with the logical digest of every tablet.
    private BackupJobInfo selfBackupJobInfo() {
        BackupJobInfo info = new BackupJobInfo();
        info.name = "snapshot_v1";
        info.backupTime = BACKUP_TIME;
        info.dbId = db.getId();
        info.dbName = db.getFullName();
        info.success = true;
        info.srcClusterId = SRC_CLUSTER;
        info.tableCommitSeqMap = Maps.newHashMap();
        info.tableCommitSeqMap.put(tbl2.getId(), COMMIT_SEQ);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = tbl2.getId();
        for (Partition part : tbl2.getPartitions()) {
            BackupPartitionInfo partInfo = new BackupPartitionInfo();
            partInfo.id = part.getId();
            partInfo.version = V1;
            for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                BackupIndexInfo idxInfo = new BackupIndexInfo();
                idxInfo.id = index.getId();
                idxInfo.schemaHash = tbl2.getSchemaHashByIndexId(index.getId());
                partInfo.indexes.put(tbl2.getIndexNameById(index.getId()), idxInfo);
                for (Tablet tablet : index.getTablets()) {
                    idxInfo.sortedTabletInfoList.add(new BackupTabletInfo(tablet.getId(), Lists.newArrayList()));
                    idxInfo.tablets.put(tablet.getId(), Lists.newArrayList());
                    idxInfo.tabletsOrder.add(tablet.getId());
                }
                // the digests are arrays aligned with the tablets
                for (int pos = 0; pos < idxInfo.tabletsOrder.size(); pos++) {
                    idxInfo.putLogicalDigestAt(pos, LogicalDigestInfo.of(digestAlgo, SIG, rootOf(part)));
                }
            }
            tblInfo.partitions.put(part.getName(), partInfo);
        }
        info.backupOlapTableObjects.put(tbl2.getName(), tblInfo);
        return info;
    }

    private static RestoreLineage lineage(BackupJobInfo info, Partition part) {
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        return RestoreJob.buildRestoreLineage(info, tblInfo, tblInfo.getPartInfo(part.getName()), RESTORE_TIME);
    }

    private BackupMeta backupMeta() {
        OlapTable remoteTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        return new BackupMeta(Lists.newArrayList(remoteTbl), Lists.<Resource>newArrayList());
    }

    private RestoreJob newJob(BackupJobInfo info, String level) {
        RestoreJob job = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, false,
                false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMeta());
        job.setReuseCheckLevel(level);
        return job;
    }

    // A non-atomic restore of the backup onto the existing test_tbl2, after checkAndPrepareMeta.
    private RestoreJob prepareJob(String level) {
        RestoreJob job = newJob(selfBackupJobInfo(), level);
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.CREATING, job.getState());
        return job;
    }

    private static com.google.common.collect.Table<Long, Long, Long> versionInfo(RestoreJob job) {
        return Deencapsulation.getField(job, "restoredVersionInfo");
    }

    private static RestoreFileMapping fileMapping(RestoreJob job) {
        return Deencapsulation.getField(job, "fileMapping");
    }

    private static com.google.common.collect.Table<Long, Long, SnapshotInfo> snapshotInfos(RestoreJob job) {
        return Deencapsulation.getField(job, "snapshotInfos");
    }

    private static List<RestoreDigestTask> digestTasks(List<AgentTask> tasks) {
        return tasks.stream().filter(t -> t instanceof RestoreDigestTask).map(t -> (RestoreDigestTask) t)
                .collect(Collectors.toList());
    }

    private static TFinishTaskRequest okReport(String root, String sig, int algo) {
        TFinishTaskRequest request = new TFinishTaskRequest();
        request.setTaskStatus(new TStatus(TStatusCode.OK));
        TLogicalDigest digest = new TLogicalDigest();
        digest.setStatusCode("OK");
        digest.setAlgoVersion(algo == 1 ? digestAlgo : algo);
        digest.setSchemaSig(sig);
        digest.setRoot(root);
        request.setLogicalDigest(digest);
        return request;
    }

    private static TFinishTaskRequest failedReport() {
        TFinishTaskRequest request = new TFinishTaskRequest();
        TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
        status.setErrorMsgs(Lists.newArrayList("boom"));
        request.setTaskStatus(status);
        return request;
    }

    // Report every digest task: the digest of a replica is the digest of the backup, unless the partition (and
    // optionally the replica of the backend) is in the map of the faulty ones.
    private void reportAll(RestoreJob job, List<RestoreDigestTask> tasks, Map<Long, TFinishTaskRequest> faulty) {
        for (RestoreDigestTask task : tasks) {
            TFinishTaskRequest report = faulty.get(task.getSignature());
            if (report == null) {
                String root = task.getPartitionId() == p1().getId() ? ROOT_P1 : ROOT_P2;
                report = okReport(root, SIG, 1);
            }
            Assertions.assertTrue(job.finishRestoreDigestTask(task, report));
        }
    }

    private List<RestoreDigestTask> newDigestTasks() {
        List<RestoreDigestTask> tasks = Lists.newArrayList();
        for (AgentTask task : submitted) {
            if (task instanceof RestoreDigestTask) {
                tasks.add((RestoreDigestTask) task);
            }
        }
        submitted.clear();
        return tasks;
    }

    private void toVerifying(RestoreJob job) {
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());
    }

    private void waitDigests(RestoreJob job) {
        Deencapsulation.invoke(job, "waitingAllDigestsFinished");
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
    // the chain of candidate conditions
    // ---------------------------------------------------------------------------------------------

    private RestoreReuseJudge.Input input(CheckLevel level) {
        BackupJobInfo info = selfBackupJobInfo();
        RestoreReuseJudge.Input in = new RestoreReuseJudge.Input();
        in.atomicRestore = false;
        in.allowLoad = false;
        in.cloudMode = false;
        in.minPartitionBytes = 100;
        in.level = level;
        in.jobInfo = info;
        in.backupTable = info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        in.backupPartition = in.backupTable.getPartInfo(CatalogMocker.TEST_PARTITION1_NAME);
        in.srcCommitSeq = COMMIT_SEQ;
        in.localTable = tbl2;
        in.localPartition = p1();
        tbl2.setState(OlapTableState.RESTORE);
        return in;
    }

    @Test
    public void testCandidateConditions() {
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));

        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.atomicRestore = true;
        Assertions.assertEquals("ATOMIC_RESTORE", RestoreReuseJudge.firstReject(in));

        in = input(CheckLevel.FULL);
        in.allowLoad = true;
        Assertions.assertEquals("ALLOW_LOAD", RestoreReuseJudge.firstReject(in));

        in = input(CheckLevel.FULL);
        tbl2.setState(OlapTableState.NORMAL);
        Assertions.assertEquals("TABLE_STATE_NORMAL", RestoreReuseJudge.firstReject(in));
        tbl2.setState(OlapTableState.RESTORE_WITH_LOAD);
        Assertions.assertEquals("TABLE_STATE_RESTORE_WITH_LOAD", RestoreReuseJudge.firstReject(in));

        // L0: no lineage, or a lineage of another source.
        in = input(CheckLevel.FULL);
        p1().setRestoreLineage(null);
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        p1().setRestoreLineage(new RestoreLineage(7, 7, 7, V1, COMMIT_SEQ, 1, 1));
        Assertions.assertEquals("L0_LINEAGE_MISMATCH", RestoreReuseJudge.firstReject(in));
        // the local partition was written
        p1().setRestoreLineage(lineage(in.jobInfo, p1()));
        p1().updateVersionForRestore(V1 + 1);
        Assertions.assertEquals("L0_LOCAL_VERSION_CHANGED", RestoreReuseJudge.firstReject(in));
        p1().updateVersionForRestore(V1);

        // unsupported cases
        in = input(CheckLevel.FULL);
        in.cloudMode = true;
        Assertions.assertEquals("CLOUD_MODE", RestoreReuseJudge.firstReject(in));
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        in = input(CheckLevel.FULL);
        Assertions.assertEquals("AGGREGATE_TABLE", RestoreReuseJudge.firstReject(in));
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        Replica replica = tablet.getReplicas().get(0);
        tablet.setCooldownConf(replica.getId(), 1);
        replica.setRemoteDataSize(100);
        Assertions.assertEquals("REMOTE_STORAGE", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        replica.setRemoteDataSize(0);

        // a tablet of the backup has no digest, except for the check level off
        in = input(CheckLevel.FULL);
        BackupIndexInfo idx = in.backupPartition.indexes.values().iterator().next();
        int pos = idx.positionOf(tabletOf(p1()));
        Assertions.assertTrue(pos >= 0);
        idx.logicalDigestRootArray.set(pos, "");
        idx.putLogicalDigestAt(pos, LogicalDigestInfo.none(LogicalDigestInfo.REASON_NOT_SUPPORTED));
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstReject(in));
        in.level = CheckLevel.OFF;
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.level = CheckLevel.SAMPLE;
        idx.clearLogicalDigests();
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstReject(in));

        // too small
        in = input(CheckLevel.FULL);
        long size = in.getSingleReplicaBytes();
        Assertions.assertTrue(size > 0);
        in.minPartitionBytes = size + 1;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstReject(in));
        in.minPartitionBytes = size;
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
    }


    // ---------------------------------------------------------------------------------------------
    // the extended L0: reverse (b) and table level (c)
    // ---------------------------------------------------------------------------------------------

    // The version of the partition and of all its replicas, as after the increments of a synchronization.
    private static void setVersion(Partition part, long version) {
        part.updateVersionForRestore(version);
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    replica.updateVersionForRestore(version);
                }
            }
        }
    }

    private RestoreLineage lineageToLocal(Partition part, long version) {
        return new RestoreLineage(db.getId(), tbl2.getId(), part.getId(), version, COMMIT_SEQ, BACKUP_TIME, 1,
                LOCAL_CLUSTER);
    }

    // The input of a partition that fails the forward check: the local partition has no lineage.
    private RestoreReuseJudge.Input inputWithoutForward(CheckLevel level) {
        RestoreReuseJudge.Input in = input(level);
        p1().setRestoreLineage(null);
        in.backupOlapTable = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        return in;
    }

    @Test
    public void testReverseL0() {
        // forward only: no lineage on the local partition
        RestoreReuseJudge.Input in = inputWithoutForward(CheckLevel.FULL);
        in.localDbId = db.getId();
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_BACKUP_LINEAGE,
                RestoreReuseJudge.REVERSE_L0.check(in));

        // the source partition in the backup was restored from this local partition, at the same version
        in.backupLineage = lineageToLocal(p1(), 2);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_REVERSE, in.l0Path);
        in.level = CheckLevel.SAMPLE;
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_REVERSE, in.l0Path);

        // the ids must all be the local ones
        for (RestoreLineage other : Lists.newArrayList(
                new RestoreLineage(db.getId() + 1, tbl2.getId(), p1().getId(), V1, COMMIT_SEQ, 1, 1),
                new RestoreLineage(db.getId(), tbl2.getId() + 1, p1().getId(), V1, COMMIT_SEQ, 1, 1),
                new RestoreLineage(db.getId(), tbl2.getId(), p2().getId(), V1, COMMIT_SEQ, 1, 1))) {
            in.backupLineage = other;
            Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.LINEAGE_MISMATCH,
                    RestoreReuseJudge.REVERSE_L0.check(in));
            Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
            Assertions.assertNull(in.l0Path);
        }

        // the versions must be equal: the local partition was written (the lineage version of the backup is not
        // looked at, the digest is the proof)
        in.backupLineage = lineageToLocal(p1(), V1);
        p1().updateVersionForRestore(V1 + 1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.VERSION_MISMATCH,
                RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertNotNull(RestoreReuseJudge.firstReject(in));
        in.backupPartition.version = V1 + 1;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.REVERSE_L0.check(in));
        p1().updateVersionForRestore(V1);

        // not allowed without a digest
        in.backupPartition.version = V1;
        in.level = CheckLevel.OFF;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.LEVEL_NOT_ALLOWED,
                RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        in.level = CheckLevel.DISABLE;
        Assertions.assertNotNull(RestoreReuseJudge.firstReject(in));
    }

    @Test
    public void testTableLevelL0() {
        RestoreReuseJudge.Input in = inputWithoutForward(CheckLevel.FULL);
        in.localDbId = db.getId();
        // no relation
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));

        // forward: the local table was restored from the source table of the backup (the local lineage is stale,
        // the increments of a synchronization moved the versions of both)
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id));
        p1().setRestoreLineage(lineage(in.jobInfo, p1()));
        setVersion(p1(), V1 + 3);
        in.backupPartition.version = V1 + 3;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.LOCAL_VERSION_CHANGED,
                RestoreReuseJudge.FORWARD_L0.check(in));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_TABLE, in.l0Path);
        // another source table
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id + 1));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId + 1, in.backupTable.id));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id));

        // reverse: the source table in the backup was restored from the local table
        tbl2.setRestoreSource(null);
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId());
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_TABLE, in.l0Path);
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId() + 1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
        in.backupTableSource = new RestoreSource(db.getId() + 1, tbl2.getId());
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId());

        // the versions differ
        in.backupPartition.version = V1 + 2;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.VERSION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertNotNull(RestoreReuseJudge.firstReject(in));
        in.backupPartition.version = V1 + 3;

        // the range differs
        PartitionInfo backupInfo = in.backupOlapTable.getPartitionInfo();
        long backupPartId = in.backupOlapTable.getPartition(p1().getName()).getId();
        backupInfo.setItem(backupPartId, false, backupInfo.getItem(CatalogMocker.TEST_PARTITION2_ID));
        PartitionInfo localInfo = tbl2.getPartitionInfo();
        PartitionItem localItem = localInfo.getItem(p1().getId());
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        backupInfo.setItem(backupPartId, false, org.apache.doris.catalog.RangePartitionItem.DUMMY_ITEM);
        Assertions.assertNotEquals(localItem, backupInfo.getItem(backupPartId));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.PARTITION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        backupInfo.setItem(backupPartId, false, localItem);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        // the range of another partition type
        PartitionInfo other = Mockito.mock(PartitionInfo.class);
        Mockito.when(other.getType()).thenReturn(org.apache.doris.catalog.PartitionType.LIST);
        Deencapsulation.setField(in.backupOlapTable, "partitionInfo", other);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.PARTITION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        Deencapsulation.setField(in.backupOlapTable, "partitionInfo", backupInfo);
        // the partition name differs: no such partition in the backup table
        Map<String, Partition> nameToPartition = Deencapsulation.getField(in.backupOlapTable, "nameToPartition");
        Partition removed = nameToPartition.remove(p1().getName());
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.PARTITION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        nameToPartition.put(p1().getName(), removed);
        // unknown backup table
        in.backupOlapTable = null;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.PARTITION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
    }

    @Test
    public void testOffLevelOnlyAcceptsForward() {
        RestoreReuseJudge.Input in = inputWithoutForward(CheckLevel.OFF);
        in.localDbId = db.getId();
        in.backupLineage = lineageToLocal(p1(), V1);
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id));
        // b and c both hold, but off judges by a only
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        for (CheckLevel level : new CheckLevel[] {CheckLevel.SAMPLE, CheckLevel.FULL}) {
            in.level = level;
            Assertions.assertNull(RestoreReuseJudge.firstReject(in));
            // the first check that passes: a does not, b does
            Assertions.assertEquals(RestoreReuseJudge.L0_REVERSE, in.l0Path);
        }
        // forward is accepted at off
        p1().setRestoreLineage(lineage(in.jobInfo, p1()));
        in = input(CheckLevel.OFF);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_FORWARD, in.l0Path);
    }

    // A restore of the backup onto the existing test_tbl2, where the local partitions have no lineage, and the
    // partitions in the backup meta carry the lineage that is set by the given function.
    private RestoreJob prepareJobWithBackupStamps(String level,
            java.util.function.Consumer<OlapTable> backupTableStamps) {
        return prepareJobWithBackupStamps(level, backupTableStamps, false);
    }

    private RestoreJob prepareJobWithBackupStamps(String level,
            java.util.function.Consumer<OlapTable> backupTableStamps, boolean keepP1Forward) {
        BackupJobInfo info = selfBackupJobInfo();
        OlapTable remoteTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        backupTableStamps.accept(remoteTbl);
        BackupMeta meta = new BackupMeta(Lists.newArrayList(remoteTbl), Lists.<Resource>newArrayList());
        RestoreJob job = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, false,
                false, env, Repository.KEEP_ON_LOCAL_REPO_ID, meta);
        job.setReuseCheckLevel(level);
        if (!keepP1Forward) {
            p1().setRestoreLineage(null);
        }
        p2().setRestoreLineage(null);
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        return job;
    }

    @Test
    public void testReverseKeepsAndIsObservable() {
        // the backup comes from a table that was restored from this local table
        RestoreJob job = prepareJobWithBackupStamps("full", remote -> {
            for (Partition part : remote.getAllPartitions()) {
                part.setRestoreLineage(lineageToLocal(part, V1));
            }
        });
        // the estimate counts the reverse path
        RestoreReuseShadowStats estimate = job.getReuseShadowStats();
        Assertions.assertEquals(2, estimate.getReusable());
        Assertions.assertEquals(0, estimate.getReusableForward());
        Assertions.assertEquals(2, estimate.getReusableReverse());
        Assertions.assertEquals(0, estimate.getReusableTable());
        Assertions.assertEquals(0, estimate.getNoLineage());

        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(2, result.getKeptByPath(RestoreReuseJudge.L0_REVERSE));
        Assertions.assertEquals(0, result.getKeptByPath(RestoreReuseJudge.L0_FORWARD));
        Assertions.assertEquals(0, result.getKeptByPath(RestoreReuseJudge.L0_TABLE));
        Assertions.assertTrue(versionInfo(job).isEmpty());
        // all replicas, by the size of each
        long all = RestoreReuseShadowStats.getAllReplicasLocalDataSize(p1())
                + RestoreReuseShadowStats.getAllReplicasLocalDataSize(p2());
        Assertions.assertEquals(all, result.getKeptBytesAllReplicas());
        Assertions.assertTrue(all > result.getKeptBytesSingleReplica());

        // the ReuseEstimate and DownloadStats columns
        List<String> info = job.getInfo(false);
        com.google.gson.JsonObject estimateJson = com.google.gson.JsonParser.parseString(
                info.get(info.size() - 3)).getAsJsonObject();
        Assertions.assertEquals(2, estimateJson.get("kept_partitions").getAsLong());
        Assertions.assertEquals(result.getKeptBytesSingleReplica(),
                estimateJson.get("kept_bytes_single_replica").getAsLong());
        Assertions.assertEquals(2, estimateJson.get("kept_b").getAsLong());
        Assertions.assertEquals(0, estimateJson.get("kept_a").getAsLong());
        Assertions.assertEquals(2, estimateJson.get("reusable_b").getAsLong());
        Assertions.assertEquals(0, estimateJson.get("download_digest_mismatch").getAsLong());
        com.google.gson.JsonObject downloadJson = com.google.gson.JsonParser.parseString(
                info.get(info.size() - 1)).getAsJsonObject();
        Assertions.assertEquals(all, downloadJson.get("kept_bytes").getAsLong());
        Assertions.assertEquals(1.0, downloadJson.get("reuse_ratio").getAsDouble(), 0.0001);
    }

    @Test
    public void testTableLevelKeepsAfterIncrementsAndCountsDownloads() {
        // the table is a replica of the backup's source table, and both moved on by the same increments
        tbl2.setRestoreSource(new RestoreSource(db.getId(), tbl2.getId()));
        RestoreJob job = prepareJobWithBackupStamps("full", remote -> {
            for (Partition part : remote.getAllPartitions()) {
                part.setRestoreLineage(null);
            }
        });
        // both partitions are candidates by c, with the lineage that a does not accept
        Assertions.assertEquals(2, job.getReuseShadowStats().getReusableTable());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // p1 has a different digest
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        faulty.put(tasks.stream().filter(t -> t.getPartitionId() == p1().getId()).findFirst().get().getSignature(),
                okReport("ffff", SIG, 1));
        reportAll(job, tasks, faulty);
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertEquals(1, result.getKeptByPath(RestoreReuseJudge.L0_TABLE));
        List<String> row = job.getInfo(false);
        com.google.gson.JsonObject estimateJson = com.google.gson.JsonParser.parseString(
                row.get(row.size() - 3)).getAsJsonObject();
        Assertions.assertEquals(1, estimateJson.get("kept_partitions").getAsLong());
        Assertions.assertEquals(1, estimateJson.get("kept_c").getAsLong());
        Assertions.assertEquals(1, estimateJson.get("download_digest_mismatch").getAsLong());
        Assertions.assertEquals(0, estimateJson.get("download_timeout").getAsLong());
        Assertions.assertEquals(0, estimateJson.get("download_not_supported").getAsLong());
        Assertions.assertEquals(0, estimateJson.get("download_sample_failed").getAsLong());
        // the partition with the mismatch is downloaded, and its lineage is gone
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertNull(p1().getRestoreLineage());
    }

    // p1 is a candidate by the forward path (a), p2 by the reverse path (b)
    private RestoreJob prepareMixedJob(String level) {
        return prepareJobWithBackupStamps(level, remote -> {
            remote.getPartition(p2().getName()).setRestoreLineage(lineageToLocal(p2(), V1));
        }, true);
    }

    @Test
    public void testReversePathIsDigestedInSampleLevel() {
        Config.restore_reuse_force_full_for_relation = true;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareMixedJob("sample");
        Assertions.assertEquals(1, job.getReuseShadowStats().getReusableForward());
        Assertions.assertEquals(1, job.getReuseShadowStats().getReusableReverse());
        toVerifying(job);
        // the b partition is digested although it is not sampled, and the a partition is the one sampled
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertTrue(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
        }
    }

    @Test
    public void testTableLevelPathsAreNotSampled() {
        Config.restore_reuse_force_full_for_relation = true;
        Config.restore_reuse_sample_ratio = 0.1;
        // both partitions are candidates by c, none is sampled
        tbl2.setRestoreSource(new RestoreSource(db.getId(), tbl2.getId()));
        RestoreJob job = prepareJobWithBackupStamps("sample", remote -> {
            for (Partition part : remote.getAllPartitions()) {
                part.setRestoreLineage(null);
            }
        });
        Assertions.assertEquals(2, job.getReuseShadowStats().getReusableTable());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
        }
    }

    @Test
    public void testForwardIsStillSampledWhenRelationIsForced() {
        Config.restore_reuse_force_full_for_relation = true;
        Config.restore_reuse_sample_ratio = 0.1;
        // both are forward: a is sampled, one partition only
        RestoreJob job = prepareJob("sample");
        toVerifying(job);
        Assertions.assertEquals(replicasOf(p1()), newDigestTasks().size());
    }

    @Test
    public void testRelationDigestMismatchDownloads() {
        Config.restore_reuse_force_full_for_relation = true;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareMixedJob("sample");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // the b partition p2 has another digest, p1 (a) is consistent
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        faulty.put(tasks.stream().filter(t -> t.getPartitionId() == p2().getId()).findFirst().get().getSignature(),
                okReport("ffff", SIG, 1));
        reportAll(job, tasks, faulty);
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertTrue(result.isKept(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH, result.getDecisions().stream()
                .filter(d -> d.partitionId == p2().getId()).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p2().getId()));
    }

    @Test
    public void testRelationIsSampledIfNotForced() {
        Config.restore_reuse_force_full_for_relation = false;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareMixedJob("sample");
        toVerifying(job);
        // one of the two is sampled, the other is kept by the sample
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()), tasks.size());
        long sampledPart = tasks.get(0).getPartitionId();
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertEquals(decision.partitionId == sampledPart ? RestoreReuseResult.KEPT_DIGEST_VERIFIED
                    : RestoreReuseResult.KEPT_SAMPLE_PASSED, decision.reason);
        }
    }

    @Test
    public void testOffLevelStillRejectsRelationWhenForced() {
        Config.restore_reuse_force_full_for_relation = true;
        RestoreJob job = prepareMixedJob("off");
        // only the forward partition is a candidate at the level off, and it is kept without any digest
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(newDigestTasks().isEmpty());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(1, job.getReuseResult().getKeptByPath(RestoreReuseJudge.L0_FORWARD));
        Assertions.assertEquals(1, job.getReuseResult().getDecisions().size());
    }

    @Test
    public void testNeedsFullDigest() {
        Assertions.assertFalse(RestoreReuseJudge.needsFullDigest(RestoreReuseJudge.L0_FORWARD, true));
        Assertions.assertTrue(RestoreReuseJudge.needsFullDigest(RestoreReuseJudge.L0_REVERSE, true));
        Assertions.assertTrue(RestoreReuseJudge.needsFullDigest(RestoreReuseJudge.L0_TABLE, true));
        Assertions.assertFalse(RestoreReuseJudge.needsFullDigest(RestoreReuseJudge.L0_REVERSE, false));
        Assertions.assertFalse(RestoreReuseJudge.needsFullDigest(null, true));
    }

    @Test
    public void testEstimateAtOffLevelCountsForwardOnly() {
        RestoreJob job = prepareJobWithBackupStamps("off", remote -> {
            for (Partition part : remote.getAllPartitions()) {
                part.setRestoreLineage(lineageToLocal(part, V1));
            }
        });
        Assertions.assertEquals(0, job.getReuseShadowStats().getReusable());
    }

    @Test
    public void testRestoreSourceIsClearedThenWritten() {
        // the backup meta carries the restore source and the lineage of the source cluster's own upstream
        RestoreSource upstream = new RestoreSource(7001, 7002);
        RestoreJob job = prepareJobWithBackupStamps("full", remote -> {
            remote.setRestoreSource(upstream);
            for (Partition part : remote.getAllPartitions()) {
                part.setRestoreLineage(new RestoreLineage(7001, 7002, 7003, V1, COMMIT_SEQ, 1, 1));
            }
        });
        // captured before the clear, which the job did in checkAndPrepareMeta
        OlapTable remote = (OlapTable) ((BackupMeta) Deencapsulation.getField(job, "backupMeta"))
                .getTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertNull(remote.getRestoreSource());
        Assertions.assertTrue(remote.getAllPartitions().stream().allMatch(p -> p.getRestoreLineage() == null));
        Assertions.assertNull(tbl2.getRestoreSource());

        // commit writes the source of this job, never the one of the backup meta
        BackupJobInfo info = Deencapsulation.getField(job, "jobInfo");
        job.stampRestoreLineage(db, 1);
        Assertions.assertEquals(new RestoreSource(info.dbId, tbl2.getId(), SRC_CLUSTER), tbl2.getRestoreSource());
        Assertions.assertNotEquals(upstream, tbl2.getRestoreSource());
        // a second restore overwrites it
        BackupJobInfo other = selfBackupJobInfo();
        other.dbId = 8001;
        Deencapsulation.setField(job, "jobInfo", other);
        job.stampRestoreLineage(db, 2);
        Assertions.assertEquals(new RestoreSource(8001, tbl2.getId(), SRC_CLUSTER), tbl2.getRestoreSource());
    }

    @Test
    public void testRestoreSourcePersists() throws Exception {
        tbl2.setRestoreSource(new RestoreSource(11, 22));
        OlapTable copy = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(tbl2), OlapTable.class);
        Assertions.assertEquals(new RestoreSource(11, 22), copy.getRestoreSource());
        // the deep copy of a backup carries it too, which is why it is cleared in the backup meta
        OlapTable backupCopy = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        Assertions.assertEquals(new RestoreSource(11, 22), backupCopy.getRestoreSource());
        // an old table without it
        tbl2.setRestoreSource(null);
        String json = GsonUtils.GSON.toJson(tbl2);
        Assertions.assertFalse(json.contains("\"rsrc\""));
        Assertions.assertNull(GsonUtils.GSON.fromJson(json, OlapTable.class)
                .getRestoreSource());
    }

    @Test
    public void testDownloadStatsReuseRatioWithKeptBytes() {
        RestoreDownloadStats stats = new RestoreDownloadStats();
        Assertions.assertEquals(0.0, stats.getReuseRatio(0), 0.0001);
        Assertions.assertEquals(1.0, stats.getReuseRatio(500), 0.0001);
        org.apache.doris.thrift.TDownloadStats reported = new org.apache.doris.thrift.TDownloadStats();
        reported.setLinkedBytes(100);
        reported.setSkippedBytes(100);
        reported.setDownloadedBytes(300);
        stats.add(reported, 3);
        Assertions.assertEquals(0.4, stats.getReuseRatio(), 0.0001);
        // (100 + 100 + 500) / (100 + 100 + 500 + 300)
        Assertions.assertEquals(0.7, stats.getReuseRatio(500), 0.0001);
        com.google.gson.JsonObject json = com.google.gson.JsonParser.parseString(stats.toJson(3, 500))
                .getAsJsonObject();
        Assertions.assertEquals(500, json.get("kept_bytes").getAsLong());
        Assertions.assertEquals(0.7, json.get("reuse_ratio").getAsDouble(), 0.0001);
        // without partition level reuse nothing changes
        json = com.google.gson.JsonParser.parseString(stats.toJson(3)).getAsJsonObject();
        Assertions.assertEquals(0, json.get("kept_bytes").getAsLong());
        Assertions.assertEquals(0.4, json.get("reuse_ratio").getAsDouble(), 0.0001);
    }

    // The incremental partitions keep their local data (0, V_l]: DownloadStats counts it in incremental_local_bytes
    // and the reuse ratio, by replica.
    private void assertIncrementalLocalBytes(RestoreJob job, RestoreReuseResult result) {
        long local = RestoreReuseShadowStats.getAllReplicasLocalDataSize(p1())
                + RestoreReuseShadowStats.getAllReplicasLocalDataSize(p2());
        Assertions.assertTrue(local > 0);
        Assertions.assertEquals(local, result.getIncrementalLocalBytesAllReplicas());
        Assertions.assertEquals(0, result.getKeptBytesAllReplicas());
        List<String> info = job.getInfo(false);
        com.google.gson.JsonObject json = com.google.gson.JsonParser.parseString(info.get(info.size() - 1))
                .getAsJsonObject();
        Assertions.assertEquals(local, json.get("incremental_local_bytes").getAsLong());
        Assertions.assertEquals(0, json.get("kept_bytes").getAsLong());
        // nothing is downloaded yet: the whole of the data is the local one
        Assertions.assertEquals(1.0, json.get("reuse_ratio").getAsDouble(), 0.0001);
    }

    @Test
    public void testDownloadStatsReuseRatioWithIncrementalLocalBytes() {
        RestoreDownloadStats stats = new RestoreDownloadStats();
        org.apache.doris.thrift.TDownloadStats reported = new org.apache.doris.thrift.TDownloadStats();
        reported.setLinkedBytes(100);
        reported.setSkippedBytes(100);
        reported.setDownloadedBytes(300);
        stats.add(reported, 3);
        // (100 + 100 + 500 + 400) / (100 + 100 + 500 + 400 + 300)
        Assertions.assertEquals(0.786, stats.getReuseRatio(500, 400), 0.0001);
        Assertions.assertEquals(0.7, stats.getReuseRatio(500), 0.0001);
        com.google.gson.JsonObject json = com.google.gson.JsonParser.parseString(stats.toJson(3, 500, 0, 400))
                .getAsJsonObject();
        Assertions.assertEquals(500, json.get("kept_bytes").getAsLong());
        Assertions.assertEquals(400, json.get("incremental_local_bytes").getAsLong());
        Assertions.assertEquals(0.786, json.get("reuse_ratio").getAsDouble(), 0.0001);
        // only incremental local data and the increment: 400 / (400 + 300)
        stats = new RestoreDownloadStats();
        stats.add(new org.apache.doris.thrift.TDownloadStats().setDownloadedBytes(300), 3);
        json = com.google.gson.JsonParser.parseString(stats.toJson(3, 0, 0, 400)).getAsJsonObject();
        Assertions.assertEquals(0.571, json.get("reuse_ratio").getAsDouble(), 0.0001);
    }

    @Test
    public void testReplicaMustBeHealthyAtTheBackupVersion() {
        Replica replica = p1().getBaseIndex().getTablets().get(0).getReplicas().get(0);
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        replica.updateVersionForRestore(V1 - 1);
        Assertions.assertEquals("REPLICA_UNHEALTHY", RestoreReuseJudge.firstReject(in));
        replica.updateVersionForRestore(V1);
        replica.setState(ReplicaState.DECOMMISSION);
        Assertions.assertEquals("REPLICA_UNHEALTHY", RestoreReuseJudge.firstReject(in));
        replica.setState(ReplicaState.NORMAL);
        replica.updateLastFailedVersion(V1 + 1);
        Assertions.assertEquals("REPLICA_UNHEALTHY", RestoreReuseJudge.firstReject(in));
    }

    @Test
    public void testConditionChainIsExtensible() {
        // A new way to pass L0 only needs to be added to the list: a forward, b reverse, c table level.
        Assertions.assertEquals(3, RestoreReuseJudge.L0_CHECKS.size());
        Assertions.assertEquals(Lists.newArrayList("a", "b", "c"), RestoreReuseJudge.L0_CHECKS.stream()
                .map(c -> c.name).collect(Collectors.toList()));
        // the mode, L0, supported, the tablet meta, the digest capability, the digest, the size, the replicas, the
        // backends of the replicas, the inverted index jobs
        Assertions.assertEquals(10, RestoreReuseJudge.CONDITIONS.size());
    }

    // ---------------------------------------------------------------------------------------------
    // levels, sampling, comparison
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testConfigDefaults() {
        // as captured before setUp changed them
        Assertions.assertEquals("full", origLevel);
        Assertions.assertFalse(origUnverified);
        Assertions.assertFalse(origHidden);
        // the reuse of the merge-on-write tables is off until it has been verified for a while
        Assertions.assertFalse(origMow);
    }

    @Test
    public void testEffectiveLevelWithoutUnverifiedKeep() {
        Config.restore_reuse_allow_unverified_keep = false;
        for (KeysType keysType : new KeysType[] {KeysType.DUP_KEYS, KeysType.UNIQUE_KEYS}) {
            Assertions.assertEquals(CheckLevel.FULL, RestoreReuseJudge.levelOfTable(CheckLevel.OFF, keysType));
            Assertions.assertEquals(CheckLevel.FULL, RestoreReuseJudge.levelOfTable(CheckLevel.SAMPLE, keysType));
            Assertions.assertEquals(CheckLevel.FULL, RestoreReuseJudge.levelOfTable(CheckLevel.FULL, keysType));
            Assertions.assertEquals(CheckLevel.DISABLE, RestoreReuseJudge.levelOfTable(CheckLevel.DISABLE, keysType));
        }
        // lifted: as requested, except that a unique table does not allow off
        Config.restore_reuse_allow_unverified_keep = true;
        Assertions.assertEquals(CheckLevel.OFF, RestoreReuseJudge.levelOfTable(CheckLevel.OFF, KeysType.DUP_KEYS));
        Assertions.assertEquals(CheckLevel.SAMPLE,
                RestoreReuseJudge.levelOfTable(CheckLevel.SAMPLE, KeysType.DUP_KEYS));
        Assertions.assertEquals(CheckLevel.DISABLE,
                RestoreReuseJudge.levelOfTable(CheckLevel.DISABLE, KeysType.DUP_KEYS));
    }

    private void assertTakenAsFull(String requested) {
        Config.restore_reuse_allow_unverified_keep = false;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob(requested);
        // every partition is digested, none is kept on the lineage or the sample
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size(), requested);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions(), requested);
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
            Assertions.assertEquals("full", decision.level);
            Assertions.assertEquals(requested, decision.requestedLevel);
            Assertions.assertFalse(decision.isUnverifiedKeep());
        }
        // SHOW RESTORE: the requested and the effective level
        List<String> info = job.getInfo(false);
        com.google.gson.JsonObject estimate = com.google.gson.JsonParser.parseString(
                info.get(info.size() - 3)).getAsJsonObject();
        Assertions.assertEquals(requested, estimate.getAsJsonObject("check_level").get("requested").getAsString());
        Assertions.assertEquals("full", estimate.getAsJsonObject("check_level").get("effective").getAsString());
        Assertions.assertEquals(0, estimate.getAsJsonObject("check_level").get("kept_unverified").getAsLong());
        com.google.gson.JsonObject download = com.google.gson.JsonParser.parseString(
                info.get(info.size() - 1)).getAsJsonObject();
        Assertions.assertEquals("full", download.getAsJsonObject("check_level").get("effective").getAsString());
        Assertions.assertEquals(requested, download.getAsJsonObject("check_level").get("requested").getAsString());
        // a decision persisted by the older version has no requested level: same as the level
        result.getDecisions().forEach(d -> d.requestedLevel = null);
        Assertions.assertEquals("full", result.levelSummary().get("requested"));
    }

    private void assertAtomicTakenAsFull(String requested) {
        // the two new switches are false: the partitions of an atomic restore are all digested, whatever is requested
        Config.restore_reuse_allow_unverified_keep = false;
        Config.restore_reuse_allow_hidden_state_models = false;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), requested);
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size(), requested);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptAtomicPartitions(), requested);
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.atomic);
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
            Assertions.assertEquals("full", decision.level);
            Assertions.assertEquals(requested, decision.requestedLevel);
        }
    }

    @Test
    public void testAtomicJobOffIsTakenAsFullByDefault() {
        assertAtomicTakenAsFull("off");
    }

    @Test
    public void testAtomicJobSampleIsTakenAsFullByDefault() {
        assertAtomicTakenAsFull("sample");
    }

    @Test
    public void testIncrementalCandidatesAreDigestedByDefault() {
        Config.restore_reuse_allow_unverified_keep = false;
        Config.restore_reuse_allow_hidden_state_models = false;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareIncrementalJob("off");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // both partitions are incremental candidates, none is skipped by the level
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getIncrementalPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.incremental);
            Assertions.assertEquals("full", decision.level);
            Assertions.assertEquals("off", decision.requestedLevel);
        }
    }

    @Test
    public void testSampleTakenAsFullByTheJob() {
        assertTakenAsFull("sample");
    }

    @Test
    public void testOffTakenAsFullByTheJob() {
        assertTakenAsFull("off");
    }

    @Test
    public void testFullStaysFullByTheJob() {
        assertTakenAsFull("full");
    }

    @Test
    public void testDefaultLevelIsFullByTheJob() {
        // no property: the default level of the config, full
        Config.restore_reuse_allow_unverified_keep = false;
        Config.restore_reuse_default_check_level = origLevel;
        RestoreJob job = prepareJob(null);
        toVerifying(job);
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), newDigestTasks().size());
    }

    @Test
    public void testUnverifiedKeepWhenAllowed() {
        Config.restore_reuse_allow_unverified_keep = true;
        // off: kept on the lineage stamp, the cluster id of the source is equal on both sides
        RestoreJob job = prepareJob("off");
        Deencapsulation.invoke(job, "allReplicasCreated");
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_L0_ONLY, decision.reason);
            Assertions.assertEquals("off", decision.level);
            Assertions.assertEquals("off", decision.requestedLevel);
            Assertions.assertTrue(decision.isUnverifiedKeep());
            Assertions.assertTrue(decision.toString().contains("UNPROVEN"), decision.toString());
        }
        Assertions.assertEquals(2, result.getKeptUnverifiedPartitions());
        Assertions.assertEquals("2", String.valueOf(result.levelSummary().get("kept_unverified")));
    }

    @Test
    public void testSampleKeepsTheRestUnprovenWhenAllowed() {
        Config.restore_reuse_allow_unverified_keep = true;
        Config.restore_reuse_force_full_for_relation = true;
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob("sample");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(1, result.getKeptUnverifiedPartitions());
        Assertions.assertEquals(1L, result.getDecisions().stream()
                .filter(d -> RestoreReuseResult.KEPT_SAMPLE_PASSED.equals(d.reason)).count());
    }

    @Test
    public void testOffWithoutClusterIdIsVerifiedByTheDigest() {
        Config.restore_reuse_allow_unverified_keep = true;
        // the local stamps were written before the cluster id was recorded
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            RestoreLineage l = part.getRestoreLineage();
            part.setRestoreLineage(new RestoreLineage(l.getSrcDbId(), l.getSrcTableId(), l.getSrcPartitionId(),
                    l.getSrcVersion(), l.getSrcCommitSeq(), l.getBackupTime(), l.getRestoreTime()));
        }
        RestoreJob job = prepareJob("off");
        // not kept on the stamp: candidates for the digest, whose level is raised to full
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
            Assertions.assertEquals("full", decision.level);
            Assertions.assertEquals("off", decision.requestedLevel);
        }
    }

    @Test
    public void testOffWithOldBackupIsVerifiedByTheDigest() {
        Config.restore_reuse_allow_unverified_keep = true;
        BackupJobInfo info = selfBackupJobInfo();
        info.srcClusterId = null;
        RestoreJob job = newJob(info, "off");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        toVerifying(job);
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), newDigestTasks().size());
    }

    @Test
    public void testClusterIdForward() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertTrue(in.clusterProven);
        // another cluster: the ids of the db, table and partition may coincide
        in.jobInfo.srcClusterId = SRC_CLUSTER + 1;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH,
                RestoreReuseJudge.FORWARD_L0.check(in));
        Assertions.assertEquals("L0_CLUSTER_MISMATCH", RestoreReuseJudge.firstReject(in));
        in.relationOnly = true;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH,
                RestoreReuseJudge.FORWARD_L0.check(in));
        in.relationOnly = false;
        // an old backup: still a candidate, but the cluster is not proved
        in.jobInfo.srcClusterId = null;
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertFalse(in.clusterProven);
        // an old stamp
        in = input(CheckLevel.FULL);
        RestoreLineage l = p1().getRestoreLineage();
        p1().setRestoreLineage(new RestoreLineage(l.getSrcDbId(), l.getSrcTableId(), l.getSrcPartitionId(),
                l.getSrcVersion(), l.getSrcCommitSeq(), l.getBackupTime(), l.getRestoreTime()));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertFalse(in.clusterProven);
        // both are old
        in.jobInfo.srcClusterId = null;
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertFalse(in.clusterProven);
        // the estimate counts the mismatch
        RestoreReuseShadowStats stats = new RestoreReuseShadowStats();
        stats.add(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH, RestoreReuseShadowStats.Unsupported.NONE, 1);
        Assertions.assertEquals(1, stats.getClusterMismatch());
        Assertions.assertEquals(0, stats.getReusable());
    }

    @Test
    public void testClusterIdReverse() {
        RestoreReuseJudge.Input in = inputWithoutForward(CheckLevel.FULL);
        in.localDbId = db.getId();
        in.localClusterId = LOCAL_CLUSTER;
        in.backupLineage = lineageToLocal(p1(), V1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertTrue(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_REVERSE));
        // the backup table was restored from a table of another cluster with the same ids
        in.backupLineage = new RestoreLineage(db.getId(), tbl2.getId(), p1().getId(), V1, COMMIT_SEQ, BACKUP_TIME, 1,
                LOCAL_CLUSTER + 1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH,
                RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertNotNull(RestoreReuseJudge.firstReject(in));
        // an old stamp in the backup: a candidate, not proved
        in.backupLineage = new RestoreLineage(db.getId(), tbl2.getId(), p1().getId(), V1, COMMIT_SEQ, BACKUP_TIME, 1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertFalse(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_REVERSE));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_REVERSE, in.l0Path);
        Assertions.assertFalse(in.clusterProven);
        // the local cluster id is unknown
        in.backupLineage = lineageToLocal(p1(), V1);
        in.localClusterId = RestoreLineage.UNKNOWN_CLUSTER_ID;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.REVERSE_L0.check(in));
        Assertions.assertFalse(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_REVERSE));
    }

    @Test
    public void testClusterIdTableLevel() {
        RestoreReuseJudge.Input in = inputWithoutForward(CheckLevel.FULL);
        in.localDbId = db.getId();
        in.localClusterId = LOCAL_CLUSTER;
        // forward: the local table was restored from the source table of the backup
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id, SRC_CLUSTER));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertTrue(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id, SRC_CLUSTER + 1));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        // an old stamp
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertFalse(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        // an old backup
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id, SRC_CLUSTER));
        in.jobInfo.srcClusterId = null;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertFalse(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        in.jobInfo.srcClusterId = SRC_CLUSTER;

        // reverse: the source table in the backup was restored from the local table
        tbl2.setRestoreSource(null);
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId(), LOCAL_CLUSTER);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertTrue(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId(), LOCAL_CLUSTER + 1);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.CLUSTER_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId());
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertFalse(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        // the forward direction with a wrong cluster does not make the reverse one wrong, and vice versa
        tbl2.setRestoreSource(new RestoreSource(in.jobInfo.dbId, in.backupTable.id, SRC_CLUSTER + 1));
        in.backupTableSource = new RestoreSource(db.getId(), tbl2.getId(), LOCAL_CLUSTER);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));
        Assertions.assertTrue(RestoreReuseJudge.clusterProven(in, RestoreReuseJudge.L0_TABLE));
        // no relation at all stays no relation
        tbl2.setRestoreSource(null);
        in.backupTableSource = null;
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.NO_TABLE_RELATION,
                RestoreReuseJudge.TABLE_L0.check(in));
    }

    @Test
    public void testClusterIdStampedFromTheBackup() {
        BackupJobInfo info = selfBackupJobInfo();
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        RestoreLineage stamp = RestoreJob.buildRestoreLineage(info, tblInfo, tblInfo.getPartInfo(p1().getName()), 1);
        Assertions.assertEquals(SRC_CLUSTER, stamp.getSrcClusterId());
        info.srcClusterId = null;
        stamp = RestoreJob.buildRestoreLineage(info, tblInfo, tblInfo.getPartInfo(p1().getName()), 1);
        Assertions.assertEquals(RestoreLineage.UNKNOWN_CLUSTER_ID, stamp.getSrcClusterId());
        info.srcClusterId = SRC_CLUSTER;
        RestoreJob job = newJob(info, "full");
        job.stampRestoreLineage(db, 1);
        Assertions.assertEquals(SRC_CLUSTER, p1().getRestoreLineage().getSrcClusterId());
        Assertions.assertEquals(SRC_CLUSTER, tbl2.getRestoreSource().getSrcClusterId());
    }

    @Test
    public void testClusterIdGsonCompatibility() {
        // the new field is absent in the json of an old version
        RestoreLineage oldLineage = GsonUtils.GSON.fromJson(
                "{\"db\":1,\"tbl\":2,\"part\":3,\"ver\":4,\"seq\":5,\"bt\":6,\"rt\":7}", RestoreLineage.class);
        Assertions.assertEquals(RestoreLineage.UNKNOWN_CLUSTER_ID, oldLineage.getSrcClusterId());
        Assertions.assertTrue(oldLineage.isSameSource(1, 2, 3));
        // and an unknown cluster id is not written, so the format of the old stamps is unchanged
        Assertions.assertFalse(GsonUtils.GSON.toJson(oldLineage).contains("cid"));
        RestoreSource oldSource = GsonUtils.GSON.fromJson("{\"db\":1,\"tbl\":2}",
                RestoreSource.class);
        Assertions.assertEquals(RestoreLineage.UNKNOWN_CLUSTER_ID, oldSource.getSrcClusterId());
        // the new one round trips, and an old reader ignores it (gson skips unknown fields)
        RestoreLineage lineage = new RestoreLineage(1, 2, 3, 4, 5, 6, 7, 99);
        Assertions.assertEquals(lineage,
                GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(lineage), RestoreLineage.class));
        Assertions.assertTrue(GsonUtils.GSON.toJson(lineage).contains("\"cid\":99"));
        Assertions.assertEquals(new RestoreSource(1, 2, 99),
                GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(new RestoreSource(1, 2, 99)),
                        RestoreSource.class));
        // the job info of an old backup has no scid, and does not write it
        BackupJobInfo info = new BackupJobInfo();
        Assertions.assertFalse(GsonUtils.GSON.toJson(info).contains("scid"));
        Assertions.assertEquals(RestoreLineage.UNKNOWN_CLUSTER_ID, info.getSrcClusterIdOrUnknown());
        info.srcClusterId = 12L;
        BackupJobInfo read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(info),
                BackupJobInfo.class);
        Assertions.assertEquals(12L, read.getSrcClusterIdOrUnknown());
        // a decision of an old version has no requested level
        RestoreReuseResult.Decision decision = GsonUtils.GSON.fromJson(
                "{\"l\":\"sample\",\"k\":true}", RestoreReuseResult.Decision.class);
        Assertions.assertNull(decision.requestedLevel);
    }

    @Test
    public void testOnlyDuplicateAndMowWithoutSequenceTablesAreReused() {
        Config.restore_reuse_allow_hidden_state_models = false;
        Config.restore_reuse_mow = false;
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Assertions.assertNull(RestoreReuseJudge.checkIncrementalModel(input(CheckLevel.FULL)));

        // unique merge-on-write, the switch of it is off (the default): downloaded
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
        Assertions.assertEquals("HIDDEN_STATE_MOW", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Assertions.assertEquals("HIDDEN_STATE_MOW", RestoreReuseJudge.checkIncrementalModel(input(CheckLevel.FULL)));
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW,
                RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));
        // restore_reuse_mow takes precedence over the switch of the hidden state models
        Config.restore_reuse_allow_hidden_state_models = true;
        Assertions.assertEquals("HIDDEN_STATE_MOW", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Assertions.assertEquals("HIDDEN_STATE_MOW",
                RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
        Config.restore_reuse_allow_hidden_state_models = false;
        // with the switch on, the version 2 digest is reused, by the whole partition and by the increment
        Config.restore_reuse_mow = true;
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Assertions.assertNull(RestoreReuseJudge.checkIncrementalModel(input(CheckLevel.FULL)));
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.NONE,
                RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));

        // unique merge-on-read: still the hidden state, only the experiment switch lifts it
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        digestAlgo = 1;
        Assertions.assertEquals("HIDDEN_STATE_MOR", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Assertions.assertEquals("HIDDEN_STATE_MOR", RestoreReuseJudge.checkIncrementalModel(input(CheckLevel.FULL)));
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOR,
                RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));
        // the incremental chain rejects it too
        Assertions.assertEquals("HIDDEN_STATE_MOR",
                RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
        // the experiment switch restores the behavior before the narrowing, for the merge-on-read tables
        Config.restore_reuse_allow_hidden_state_models = true;
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        // back to duplicate
        Config.restore_reuse_allow_hidden_state_models = false;
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
    }

    // A merge-on-read table with a sequence column is never reused, the experiment switch does not lift it.
    @Test
    public void testMorWithSequenceColumnIsNeverReused() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        digestAlgo = 1;
        Config.restore_reuse_allow_hidden_state_models = true;
        try {
            Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            tbl2.setSequenceMapCol("v1");
            Assertions.assertEquals("HIDDEN_STATE_MOR", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            Assertions.assertEquals("HIDDEN_STATE_MOR",
                    RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
            Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOR,
                    RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));
            tbl2.setSequenceMapCol(null);
            Column seq = new Column(Column.SEQUENCE_COL, org.apache.doris.catalog.Type.INT);
            seq.setIsVisible(false);
            seq.setAggregationType(org.apache.doris.catalog.AggregateType.NONE, false);
            tbl2.getBaseSchema(true).add(seq);
            try {
                Assertions.assertTrue(tbl2.hasSequenceCol());
                Assertions.assertEquals("HIDDEN_STATE_MOR", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            } finally {
                tbl2.getBaseSchema(true).remove(seq);
            }
        } finally {
            Config.restore_reuse_allow_hidden_state_models = false;
            tbl2.setSequenceMapCol(null);
        }
    }

    @Test
    public void testMowWithSequenceColumnIsNeverReused() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        // a sequence column, or a sequence mapping column
        tbl2.setSequenceMapCol("v1");
        for (boolean allowHidden : new boolean[] {false, true}) {
            Config.restore_reuse_allow_hidden_state_models = allowHidden;
            Assertions.assertEquals("HIDDEN_STATE_MOW_SEQUENCE", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            Assertions.assertEquals("HIDDEN_STATE_MOW_SEQUENCE",
                    RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
            Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW_SEQUENCE,
                    RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));
        }
        tbl2.setSequenceMapCol(null);
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Column seq = new Column(Column.SEQUENCE_COL, org.apache.doris.catalog.Type.INT);
        seq.setIsVisible(false);
        seq.setAggregationType(org.apache.doris.catalog.AggregateType.NONE, false);
        tbl2.getBaseSchema(true).add(seq);
        try {
            Assertions.assertTrue(tbl2.hasSequenceCol());
            Assertions.assertEquals("HIDDEN_STATE_MOW_SEQUENCE", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        } finally {
            tbl2.getBaseSchema(true).remove(seq);
        }
        // restore_reuse_mow off comes first
        tbl2.setSequenceMapCol("v1");
        Config.restore_reuse_mow = false;
        Assertions.assertEquals("HIDDEN_STATE_MOW", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        tbl2.setSequenceMapCol(null);
    }

    // The digest of algorithm version 1 of a merge-on-write table skips the rows with a delete sign: never trusted,
    // whatever the switches say. Merge-on-read and duplicate digests are of version 1 and fine.
    @Test
    public void testMowDigestOfAlgorithmVersion1IsNeverTrusted() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        for (boolean allowHidden : new boolean[] {false, true}) {
            Config.restore_reuse_allow_hidden_state_models = allowHidden;
            digestAlgo = 1;
            Assertions.assertEquals("HIDDEN_STATE_MOW_DIGEST_V1", RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            Assertions.assertEquals("HIDDEN_STATE_MOW_DIGEST_V1",
                    RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
            digestAlgo = 2;
            Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
            Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
        }
        // no digest at all is the other reason, and takes precedence
        digestAlgo = 1;
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId())).clearLogicalDigests();
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstReject(in));
        // the duplicate and the merge-on-read tables are of version 1
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
        Assertions.assertNull(RestoreReuseJudge.firstReject(input(CheckLevel.FULL)));
    }

    // The backup digest of a tablet which the BE could not make (NOT_SUPPORTED: a DELETE condition, a sequence
    // column) keeps the partition off the whole keep and off the incremental path: downloaded whole at the decision,
    // no task fails with an error which can not be retried.
    @Test
    public void testNotSupportedBackupDigestKeepsThePartitionOutOfEveryPath() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
        for (boolean incremental : new boolean[] {false, true}) {
            RestoreReuseJudge.Input in = incremental ? incrementalInput(CheckLevel.FULL) : input(CheckLevel.FULL);
            BackupIndexInfo idx = in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId()));
            // the BE reported NOT_SUPPORTED for the first tablet, the others have their digests
            idx.clearLogicalDigests();
            idx.putLogicalDigestAt(0, LogicalDigestInfo.none(LogicalDigestInfo.REASON_NOT_SUPPORTED));
            for (int pos = 1; pos < idx.getTabletCount(); pos++) {
                idx.putLogicalDigestAt(pos, LogicalDigestInfo.of(digestAlgo, SIG, ROOT_P1));
            }
            Assertions.assertEquals("NO_DIGEST", incremental ? RestoreReuseJudge.firstRejectIncremental(in)
                    : RestoreReuseJudge.firstReject(in), "incremental " + incremental);
        }
    }

    @Test
    public void testMowTablesAreDownloadedByTheJobWhenTheSwitchIsOff() {
        Config.restore_reuse_allow_hidden_state_models = false;
        Config.restore_reuse_mow = false;
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
        RestoreJob job = prepareJob("full");
        // no candidate, everything is downloaded
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get("HIDDEN_STATE_MOW"));
        Assertions.assertEquals(2, versionInfo(job).size());
        // the estimate does not count them as reusable
        RestoreReuseShadowStats estimate = job.getReuseShadowStats();
        Assertions.assertEquals(0, estimate.getReusable());
        Assertions.assertEquals(2, estimate.getL0PassedButHiddenStateMow());
        Assertions.assertEquals(0, estimate.getL0PassedButHiddenStateMor());
    }

    @Test
    public void testMowTablesAreReusedByTheJobWhenTheSwitchIsOn() {
        Config.restore_reuse_allow_hidden_state_models = false;
        Config.restore_reuse_mow = true;
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        // proved by the digest of the version 2: both partitions are kept
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        RestoreReuseShadowStats estimate = job.getReuseShadowStats();
        Assertions.assertEquals(2, estimate.getReusable());
    }

    // the backup of the version 1 digest of a merge-on-write table is downloaded and counted by its own reason,
    // not as reusable
    @Test
    public void testMowDigestOfVersion1IsDownloadedByTheJob() {
        Config.restore_reuse_allow_hidden_state_models = true;
        Config.restore_reuse_mow = true;
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 1;
        RestoreJob v1 = prepareJob("full");
        Assertions.assertTrue(v1.getReuseResult().getDecisions().isEmpty());
        Assertions.assertEquals(2L, (long) v1.getReuseResult().getRejected().get("HIDDEN_STATE_MOW_DIGEST_V1"));
        Assertions.assertEquals(0, v1.getReuseShadowStats().getReusable());
        Assertions.assertEquals(2, v1.getReuseShadowStats().getL0PassedButHiddenStateMowDigestV1());
    }

    @Test
    public void testShadowStatsDoNotCountHiddenStateAsReusable() {
        RestoreReuseShadowStats stats = new RestoreReuseShadowStats();
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW,
                100);
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOR,
                100);
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOR,
                100, RestoreReuseJudge.L0_REVERSE);
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE,
                RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW_SEQUENCE, 100);
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE,
                RestoreReuseShadowStats.Unsupported.HIDDEN_STATE_MOW_DIGEST_V1, 100);
        Assertions.assertEquals(5, stats.getPartitions());
        Assertions.assertEquals(1, stats.getL0PassedButHiddenStateMowSequence());
        Assertions.assertEquals(1, stats.getL0PassedButHiddenStateMowDigestV1());
        Assertions.assertEquals(0, stats.getReusable());
        Assertions.assertEquals(0, stats.getReusableBytesSingleReplica());
        Assertions.assertEquals(0, stats.getReusableForward() + stats.getReusableReverse() + stats.getReusableTable());
        Assertions.assertEquals(1, stats.getL0PassedButHiddenStateMow());
        Assertions.assertEquals(2, stats.getL0PassedButHiddenStateMor());
        stats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.NONE, 100);
        Assertions.assertEquals(1, stats.getReusable());
    }

    @Test
    public void testCheckLevel() {
        Assertions.assertEquals(CheckLevel.OFF, CheckLevel.parse("OFF", "sample"));
        Assertions.assertEquals(CheckLevel.FULL, CheckLevel.parse(" full ", "sample"));
        Assertions.assertEquals(CheckLevel.DISABLE, CheckLevel.parse("disable", "sample"));
        // absent or invalid: the default, and sample if the default is invalid too
        Assertions.assertEquals(CheckLevel.FULL, CheckLevel.parse(null, "full"));
        Assertions.assertEquals(CheckLevel.FULL, CheckLevel.parse("bad", "full"));
        Assertions.assertEquals(CheckLevel.SAMPLE, CheckLevel.parse(null, "bad"));
        Assertions.assertEquals(CheckLevel.SAMPLE, CheckLevel.parse(null, null));

        // unique tables do not allow off
        Assertions.assertEquals(CheckLevel.SAMPLE, RestoreReuseJudge.levelOfTable(CheckLevel.OFF, KeysType.UNIQUE_KEYS));
        Assertions.assertEquals(CheckLevel.OFF, RestoreReuseJudge.levelOfTable(CheckLevel.OFF, KeysType.DUP_KEYS));
        Assertions.assertEquals(CheckLevel.FULL, RestoreReuseJudge.levelOfTable(CheckLevel.FULL, KeysType.UNIQUE_KEYS));
    }

    @Test
    public void testPickSample() {
        List<Integer> pool = Lists.newArrayList();
        for (int i = 0; i < 20; i++) {
            pool.add(i);
        }
        Random random = new Random(1);
        Assertions.assertEquals(2, RestoreReuseJudge.pickSample(pool, 0.1, random).size());
        // at least one
        Assertions.assertEquals(1, RestoreReuseJudge.pickSample(pool, 0.0, random).size());
        Assertions.assertEquals(1, RestoreReuseJudge.pickSample(Lists.newArrayList(5), 0.1, random).size());
        // at most all, no duplicates
        Assertions.assertEquals(20, Sets.newHashSet(RestoreReuseJudge.pickSample(pool, 5, random)).size());
        Assertions.assertTrue(RestoreReuseJudge.pickSample(Lists.<Integer>newArrayList(), 0.5, random).isEmpty());
    }

    @Test
    public void testCompareTablet() {
        LogicalDigestInfo expected = LogicalDigestInfo.of(1, SIG, "abcd");
        Assertions.assertNull(RestoreReuseJudge.compareTablet(expected, Lists.newArrayList(
                LogicalDigestInfo.of(1, SIG, "abcd"), LogicalDigestInfo.of(1, SIG, "ABCD"))));
        // one replica is different
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH, RestoreReuseJudge.compareTablet(expected,
                Lists.newArrayList(LogicalDigestInfo.of(1, SIG, "abcd"), LogicalDigestInfo.of(1, SIG, "abce"),
                        LogicalDigestInfo.of(1, SIG, "abcd"))));
        // the schema signature or the algorithm version is different
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH, RestoreReuseJudge.compareTablet(expected,
                Lists.newArrayList(LogicalDigestInfo.of(1, "other", "abcd"))));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH, RestoreReuseJudge.compareTablet(expected,
                Lists.newArrayList(LogicalDigestInfo.of(2, SIG, "abcd"))));
        // no digest of a replica, or of the backup
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR, RestoreReuseJudge.compareTablet(expected,
                Lists.newArrayList(LogicalDigestInfo.of(1, SIG, "abcd"),
                        LogicalDigestInfo.none(LogicalDigestInfo.REASON_ERROR))));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR, RestoreReuseJudge.compareTablet(expected,
                Lists.newArrayList((LogicalDigestInfo) null)));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR, RestoreReuseJudge.compareTablet(null,
                Lists.newArrayList(LogicalDigestInfo.of(1, SIG, "abcd"))));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR,
                RestoreReuseJudge.compareTablet(expected, Lists.<LogicalDigestInfo>newArrayList()));
    }

    // ---------------------------------------------------------------------------------------------
    // selecting the candidates in the job
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testSwitchOffKeepsTheBehavior() {
        Config.enable_restore_partition_reuse = false;
        RestoreJob job = prepareJob(null);
        Assertions.assertNull(job.getReuseResult());
        Assertions.assertEquals(2, versionInfo(job).size());
        // the lineage of the overwritten partitions is invalidated at once, as before
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNull(p2().getRestoreLineage());

        // allReplicasCreated goes to SNAPSHOTING directly, with snapshot tasks of all partitions.
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()),
                submitted.stream().filter(t -> t instanceof SnapshotTask).count());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
    }

    @Test
    public void testPropertyDisable() {
        RestoreJob job = prepareJob("disable");
        Assertions.assertNull(job.getReuseResult());
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertNull(p1().getRestoreLineage());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()),
                submitted.stream().filter(t -> t instanceof SnapshotTask).count());
    }

    @Test
    public void testNoCandidateSkipsVerifying() {
        // p1 was written after the restore, p2 is too small.
        p1().updateVersionForRestore(V1 + 1);
        Config.restore_reuse_min_partition_bytes = 3001;
        RestoreJob job = prepareJob(null);
        Assertions.assertEquals(0, job.getReuseResult().getDecisions().size());
        Assertions.assertEquals(1L, (long) job.getReuseResult().getRejected().get("L0_LOCAL_VERSION_CHANGED"));
        Assertions.assertEquals(1L, (long) job.getReuseResult().getRejected().get("TOO_SMALL"));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
    }

    @Test
    public void testCandidatesKeepTheirLineageUntilDecided() {
        RestoreJob job = prepareJob(null);
        Assertions.assertNotNull(job.getReuseResult());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());
        Assertions.assertEquals(2, versionInfo(job).size());
    }

    @Test
    public void testAtomicRestoreAndAllowLoadAreNotCandidates() {
        RestoreJob job = new RestoreJob("l", "2024-01-01 00:00:00", db.getId(), db.getFullName(), selfBackupJobInfo(),
                true /* allow load */, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false,
                false, false, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMeta());
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get("ALLOW_LOAD"));
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
    }

    // ---------------------------------------------------------------------------------------------
    // VERIFYING
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testAllKeptSkipsSnapshotDownloadAndMove() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // one task for each replica of the 2 partitions, at the local visible version
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertEquals(job.getJobId(), task.getJobId());
        }
        Assertions.assertEquals(tasks.size(), tasks.stream().map(AgentTask::getSignature).distinct().count());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof SnapshotTask));

        // still waiting
        reportAll(job, tasks.subList(0, tasks.size() - 1), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());

        reportAll(job, tasks.subList(tasks.size() - 1, tasks.size()), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());

        // both are kept: nothing to snapshot, download or move, and they are not in restoredVersionInfo
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(0, result.getDownloadedPartitions());
        Assertions.assertEquals(RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p1())
                + RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p2()), result.getKeptBytesSingleReplica());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
        }
        Assertions.assertTrue(versionInfo(job).isEmpty());
        Assertions.assertTrue(fileMapping(job).getMapping().isEmpty());
        Assertions.assertTrue(submitted.isEmpty());
        // the lineage is not invalidated
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());

        // no move task
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DirMoveTask));
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());

        // commit: versions are untouched, the lineage is written again with the time of this restore
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(V1, p2().getVisibleVersion());
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            Assertions.assertEquals(lineage(selfBackupJobInfo(), part).getSrcVersion(),
                    part.getRestoreLineage().getSrcVersion());
            Assertions.assertEquals(job.getFinishedTime(), part.getRestoreLineage().getRestoreTime());
            Assertions.assertEquals(org.apache.doris.catalog.Partition.PartitionState.NORMAL, part.getState());
            for (Replica replica : part.getBaseIndex().getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(V1, replica.getVersion());
            }
        }
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
    }

    @Test
    public void testOneReplicaDiffersDownloadsOnlyThatPartition() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // one replica of p1 has a different root
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        RestoreDigestTask bad = tasks.stream().filter(t -> t.getPartitionId() == p1().getId()).skip(1).findFirst().get();
        faulty.put(bad.getSignature(), okReport("ffff", SIG, 1));
        reportAll(job, tasks, faulty);
        waitDigests(job);

        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.partitionId == p1().getId()) {
                Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH, decision.reason);
            }
        }
        // p1 is restored as usual, p2 is not
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
        Assertions.assertTrue(fileMapping(job).getMapping().keySet().stream()
                .allMatch(chain -> chain.getPartId() == p1().getId()));
        Assertions.assertEquals(replicasOf(p1()), fileMapping(job).getMapping().size());
        // only p1 is snapshotted
        List<SnapshotTask> snapshotTasks = submitted.stream().filter(t -> t instanceof SnapshotTask)
                .map(t -> (SnapshotTask) t).collect(Collectors.toList());
        Assertions.assertEquals(replicasOf(p1()), snapshotTasks.size());
        Assertions.assertTrue(snapshotTasks.stream().allMatch(t -> t.getPartitionId() == p1().getId()));
        // the lineage of p1 is invalidated, p2 keeps it
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());

        // download and move follow the snapshots, so only p1 has them
        for (SnapshotTask task : snapshotTasks) {
            TFinishTaskRequest report = new TFinishTaskRequest();
            report.setTaskStatus(new TStatus(TStatusCode.OK));
            report.setSnapshotPath("/path/snapshot");
            Assertions.assertTrue(job.finishTabletSnapshotTask(task, report));
        }
        submitted.clear();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        List<DirMoveTask> moves = submitted.stream().filter(t -> t instanceof DirMoveTask)
                .map(t -> (DirMoveTask) t).collect(Collectors.toList());
        Assertions.assertEquals(replicasOf(p1()), moves.size());
        Assertions.assertTrue(moves.stream().allMatch(t -> t.getPartitionId() == p1().getId()));
        Assertions.assertTrue(snapshotInfos(job).values().stream().allMatch(i -> i.getPartitionId() == p1().getId()));

        // commit: p1 gets the backup version, p2 is kept as it is
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(V1, p2().getVisibleVersion());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());
    }

    @Test
    public void testSchemaSigDifferenceDownloads() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        for (RestoreDigestTask task : tasks) {
            if (task.getPartitionId() == p2().getId()) {
                faulty.put(task.getSignature(), okReport(ROOT_P2, "another-schema", 1));
            }
        }
        reportAll(job, tasks, faulty);
        waitDigests(job);
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(job.getReuseResult().isKept(tbl2.getId(), p1().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH, job.getReuseResult().getDecisions()
                .stream().filter(d -> !d.kept).findFirst().get().reason);
    }

    @Test
    public void testFailedTaskAndUnsupportedDownload() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        // a failed task in p1, a report without digest (an old backend) in p2
        faulty.put(tasks.stream().filter(t -> t.getPartitionId() == p1().getId()).findFirst().get().getSignature(),
                failedReport());
        TFinishTaskRequest noDigest = new TFinishTaskRequest();
        noDigest.setTaskStatus(new TStatus(TStatusCode.OK));
        faulty.put(tasks.stream().filter(t -> t.getPartitionId() == p2().getId()).findFirst().get().getSignature(),
                noDigest);
        reportAll(job, tasks, faulty);
        waitDigests(job);
        Assertions.assertEquals(0, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(job.getReuseResult().getDecisions().stream()
                .allMatch(d -> RestoreReuseResult.DOWNLOAD_DIGEST_ERROR.equals(d.reason)));
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()),
                submitted.stream().filter(t -> t instanceof SnapshotTask).count());
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNull(p2().getRestoreLineage());
    }

    @Test
    public void testTimeoutDownloadsTheUnfinished() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // p2 is done, one task of p1 is not
        reportAll(job, tasks.stream().filter(t -> t.getPartitionId() == p2().getId()).collect(Collectors.toList()),
                Maps.newHashMap());
        reportAll(job, tasks.stream().filter(t -> t.getPartitionId() == p1().getId()).skip(1)
                .collect(Collectors.toList()), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());

        Config.restore_digest_timeout_s = 1;
        Deencapsulation.setField(job, "verifyRoundStartMs", System.currentTimeMillis() - 5000);
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_TIMEOUT, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        // a report that comes after the timeout is ignored
        Assertions.assertTrue(job.finishRestoreDigestTask(tasks.get(0), okReport(ROOT_P1, SIG, 1)));
    }

    @Test
    public void testUnavailableBackendDownloads() {
        Mockito.when(systemInfo.getBackend(CatalogMocker.BACKEND1_ID)).thenReturn(null);
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // no task for the replicas on the missing backend
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()) - 4, tasks.size());
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(0, job.getReuseResult().getKeptPartitions());
    }

    @Test
    public void testLevelOffKeepsWithoutDigest() {
        RestoreJob job = prepareJob("off");
        // the lineage of the candidates is kept until they are decided
        Assertions.assertNotNull(p1().getRestoreLineage());
        Deencapsulation.invoke(job, "allReplicasCreated");
        // no digest to compute: VERIFYING is skipped
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        Assertions.assertEquals(0, submitted.size());
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(2, job.getReuseResult().getDecisions().size());
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertEquals(RestoreReuseResult.KEPT_L0_ONLY, decision.reason);
            Assertions.assertEquals("off", decision.level);
        }
        Assertions.assertTrue(versionInfo(job).isEmpty());
        Assertions.assertTrue(fileMapping(job).getMapping().isEmpty());
    }

    @Test
    public void testUniqueTableUpgradesOffToSample() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob("off");
        // not kept on the lineage alone, they need a digest
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());
        // sampled: one of the two partitions
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()), tasks.size());
    }

    @Test
    public void testSampleMismatchUpgradesTheRestToFull() {
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob("sample");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // only the sampled partition (at least one) is computed first
        Assertions.assertEquals(replicasOf(p1()), tasks.size());
        long sampledPart = tasks.get(0).getPartitionId();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        faulty.put(tasks.get(1).getSignature(), okReport("ffff", SIG, 1));
        reportAll(job, tasks, faulty);
        waitDigests(job);

        // the other partition is verified too, in a second round
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());
        List<RestoreDigestTask> second = newDigestTasks();
        Assertions.assertEquals(replicasOf(p2()), second.size());
        Assertions.assertTrue(second.stream().noneMatch(t -> t.getPartitionId() == sampledPart));
        Assertions.assertEquals(2, (int) Deencapsulation.getField(job, "verifyRound"));
        reportAll(job, second, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertFalse(result.isKept(tbl2.getId(), sampledPart));
        RestoreReuseResult.Decision other = result.getDecisions().stream()
                .filter(d -> d.partitionId != sampledPart).findFirst().get();
        Assertions.assertTrue(other.kept);
        Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, other.reason);
        Assertions.assertEquals("full", other.level);
    }

    @Test
    public void testSamplePassedKeepsTheRestWithoutDigest() {
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob("sample");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()), tasks.size());
        long sampledPart = tasks.get(0).getPartitionId();
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertEquals(decision.partitionId == sampledPart ? RestoreReuseResult.KEPT_DIGEST_VERIFIED
                    : RestoreReuseResult.KEPT_SAMPLE_PASSED, decision.reason);
        }
    }

    @Test
    public void testSampleFailureDownloadsTheRest() {
        Config.restore_reuse_sample_ratio = 0.1;
        RestoreJob job = prepareJob("sample");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        long sampledPart = tasks.get(0).getPartitionId();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        faulty.put(tasks.get(0).getSignature(), failedReport());
        reportAll(job, tasks, faulty);
        waitDigests(job);
        // an uncertain sample proves nothing about the others, no second round
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(0, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_SAMPLE_FAILED, job.getReuseResult().getDecisions()
                .stream().filter(d -> d.partitionId != sampledPart).findFirst().get().reason);
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()),
                submitted.stream().filter(t -> t instanceof SnapshotTask).count());
    }

    @Test
    public void testVersionChangedWhileVerifyingDownloads() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        reportAll(job, tasks, Maps.newHashMap());
        // a write sneaks in after the digests are computed
        p1().updateVersionForRestore(V1 + 1);
        waitDigests(job);
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, job.getReuseResult().getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
    }

    // A load that was committed before the job started and is not published yet: the version is still the one of the
    // backup and the digests prove it, but the partition is about to change.
    @Test
    public void testLoadCommittedWhileVerifyingDownloads() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        p1().setNextVersion(V1 + 2);
        waitDigests(job);
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, job.getReuseResult().getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
    }

    // why the candidate of the partition does not stand when the decisions are fixed, null if it stands
    private String changeOf(RestoreJob job, Partition part) {
        return Deencapsulation.invoke(job, "findChangeOfCandidate", db, candidateOf(job, part),
                schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs());
    }

    // A tablet without a replica proves nothing, whatever the digests said of the replicas it had.
    @Test
    public void testTabletWithoutReplicaWhileVerifyingChangesTheCandidate() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        Assertions.assertNull(changeOf(job, p1()));
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        for (Replica replica : Lists.newArrayList(tablet.getReplicas())) {
            tablet.deleteReplica(replica);
        }
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, changeOf(job, p1()));
        Assertions.assertNull(changeOf(job, p2()));
    }

    // A non-atomic restore holds the partitions in the RESTORE state: no replica is added, repaired or moved while it
    // runs, and the loss of one leaves the others as the digests proved them.
    @Test
    public void testNonAtomicLostReplicaWhileVerifyingKeepsThePartition() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        tablet.deleteReplica(tablet.getReplicas().get(0));
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(versionInfo(job).isEmpty());
    }

    // What proves a partition kept by the digest is the data the digests were computed of, not the token: a taint of
    // the token afterwards (an admin operation on a replica) changes neither the decision nor the check before the
    // commit, and the taint stays on the partition, which is not given a name.
    @Test
    public void testPartitionProvedByTheDigestKeepsWhenItsTokenIsTaintedWhileVerifying() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        PartitionStateToken.taint(p1());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(2, job.getReuseResult().countKeptReason(RestoreReuseResult.KEPT_DIGEST_VERIFIED));
        Assertions.assertTrue(job.checkKeptPartitions().ok());
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertTrue(PartitionStateToken.isTainted(p1()));
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertFalse(PartitionStateToken.isTainted(p2()));
    }

    // ---------------------------------------------------------------------------------------------
    // cancel, persistence and replay, the recheck before commit
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testCancelWhileVerifyingChangesNothingLocal() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        newDigestTasks();
        Assertions.assertTrue(job.cancel().ok());
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(V1, p2().getVisibleVersion());
        // the lineage was never touched, the next restore can still reuse the partitions
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());
        Assertions.assertEquals(Partition.PartitionState.NORMAL, p1().getState());
        // a late report is ignored
        Assertions.assertTrue(job.finishRestoreDigestTask(new RestoreDigestTask(CatalogMocker.BACKEND1_ID, 1,
                job.getJobId(), db.getId(), tbl2.getId(), p1().getId(), tbl2.getId(), tabletOf(p1()), 1, V1, 0),
                okReport(ROOT_P1, SIG, 1)));
    }

    // The digest batch is kept by the job like the other batches of a restore, so that a cancel stops it and no
    // digest task is registered to AgentTaskQueue after the job is cancelled.
    @Test
    public void testCancelWhileVerifyingStopsTheDigestBatch() {
        List<AgentBatchTask> batches = Lists.newArrayList();
        mockedExecutor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)))
                .thenAnswer(inv -> {
                    AgentBatchTask batch = inv.getArgument(0);
                    batches.add(batch);
                    submitted.addAll(batch.getAllTasks());
                    return true;
                });
        RestoreJob job = prepareJob("full");
        batches.clear();
        toVerifying(job);
        Assertions.assertFalse(newDigestTasks().isEmpty());
        Assertions.assertEquals(1, batches.size());
        AgentBoundedBatchTask digestBatch = (AgentBoundedBatchTask) batches.get(0);
        List<AgentBoundedBatchTask> submittedBatchTasks = Deencapsulation.getField(job, "submittedBatchTasks");
        Assertions.assertTrue(submittedBatchTasks.contains(digestBatch));

        Assertions.assertTrue(job.cancel().ok());
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue((boolean) Deencapsulation.getField(digestBatch, "cancelled"));
        Assertions.assertTrue(submittedBatchTasks.isEmpty());
    }

    // A timeout of a digest round removes the unfinished digest tasks from AgentTaskQueue: they are never reported
    // and never finish, so the batch of the round, which sends a task of a backend only when a task sent before has
    // finished, is cancelled first, or it would wait for them forever.
    @Test
    public void testDigestTimeoutStopsTheDigestBatch() {
        List<AgentBatchTask> batches = Lists.newArrayList();
        mockedExecutor.when(() -> AgentTaskExecutor.submit(Mockito.any(AgentBatchTask.class)))
                .thenAnswer(inv -> {
                    AgentBatchTask batch = inv.getArgument(0);
                    batches.add(batch);
                    submitted.addAll(batch.getAllTasks());
                    return true;
                });
        RestoreJob job = prepareJob("full");
        batches.clear();
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(1, batches.size());
        AgentBoundedBatchTask digestBatch = (AgentBoundedBatchTask) batches.get(0);
        // p2 is done, the tasks of p1 are not
        reportAll(job, tasks.stream().filter(t -> t.getPartitionId() == p2().getId()).collect(Collectors.toList()),
                Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.VERIFYING, job.getState());
        Assertions.assertFalse((boolean) Deencapsulation.getField(digestBatch, "cancelled"));

        Config.restore_digest_timeout_s = 1;
        Deencapsulation.setField(job, "verifyRoundStartMs", System.currentTimeMillis() - 5000);
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue((boolean) Deencapsulation.getField(digestBatch, "cancelled"));
        Assertions.assertNull(Deencapsulation.getField(job, "digestBatchTask"));
        // the batch sends nothing more and stops
        digestBatch.run();
        Assertions.assertTrue(digestBatch.isStopped());
    }

    @Test
    public void testPersistAndReplay() throws Exception {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        faulty.put(tasks.stream().filter(t -> t.getPartitionId() == p1().getId()).findFirst().get().getSignature(),
                okReport("ffff", SIG, 1));
        reportAll(job, tasks, faulty);
        waitDigests(job);
        // the DOWNLOAD edit log
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOAD);
        RestoreJob replayed = writeAndRead(job);

        RestoreReuseResult result = replayed.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.getDecisions().size());
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(job.getReuseResult().toString(), result.toString());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH, result.getDecisions().stream()
                .filter(d -> !d.kept).findFirst().get().reason);
        Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, result.getDecisions().stream()
                .filter(d -> d.kept).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(replayed).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(replayed).contains(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(replicasOf(p1()), fileMapping(replayed).getMapping().size());

        // the follower replays it: the lineage of the partition to download is invalidated, the kept one stays.
        p1().setRestoreLineage(lineage(selfBackupJobInfo(), p1()));
        p2().setRestoreLineage(lineage(selfBackupJobInfo(), p2()));
        p1().setState(Partition.PartitionState.NORMAL);
        replayed.setEnv(env);
        replayed.replayRun();
        Assertions.assertNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());
        Assertions.assertEquals(Partition.PartitionState.RESTORE, p2().getState());

        // the finished job (the log written at the end) keeps the result, and the follower commits the same
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        RestoreJob finished = writeAndRead(job);
        Assertions.assertEquals(1, finished.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(RestoreJobState.FINISHED, finished.getState());
    }

    @Test
    public void testGsonWithoutReuseResult() throws Exception {
        // A job written by an FE without the field (or with the switch off).
        Config.enable_restore_partition_reuse = false;
        RestoreJob job = prepareJob(null);
        RestoreJob replayed = writeAndRead(job);
        Assertions.assertNull(replayed.getReuseResult());
        String json = GsonUtils.GSON.toJson(job);
        Assertions.assertFalse(json.contains("\"rru\""));
        // the working state is not persisted
        Assertions.assertFalse(json.contains("digestResults"));
        Assertions.assertFalse(json.contains("reuseCandidates"));
    }

    private RestoreJob keptJobAtCommit() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        return job;
    }

    @Test
    public void testRecheckBeforeCommitFailsTheJob() {
        RestoreJob job = keptJobAtCommit();
        // a write that should never happen
        p2().updateVersionForRestore(V1 + 3);
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("changed from " + V1 + " to " + (V1 + 3)), st.getErrMsg());
        Assertions.assertTrue(st.getErrMsg().contains("p2"), st.getErrMsg());
        // nothing is committed: still RESTORE state and the version is not rewritten
        Assertions.assertEquals(OlapTableState.RESTORE, tbl2.getState());
        Assertions.assertEquals(V1 + 3, p2().getVisibleVersion());

        // before any tablet is moved
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DirMoveTask));
    }

    @Test
    public void testRecheckFailsWhenTheKeptPartitionIsDropped() {
        RestoreJob job = keptJobAtCommit();
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        Partition p1 = p1();
        idToPartition.remove(p1.getId());
        nameToPartition.remove(p1.getName());
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("has been dropped"), st.getErrMsg());
    }

    @Test
    public void testReplayDoesNotRecheck() {
        RestoreJob job = keptJobAtCommit();
        p2().updateVersionForRestore(V1 + 3);
        // the follower trusts the master
        Status st = job.allTabletCommitted(true);
        Assertions.assertTrue(st.ok(), st.toString());
    }

    // ---------------------------------------------------------------------------------------------
    // incremental append
    // ---------------------------------------------------------------------------------------------

    private static final long V2 = V1 + 4;

    // The backup of test_tbl2 taken at V2 (the local partitions are at V1), kept on local, with the manifest and the
    // decomposed digest of every tablet.
    private BackupJobInfo incrementalJobInfo() {
        BackupJobInfo info = selfBackupJobInfo();
        info.manifestVersion = BackupJobInfo.MANIFEST_VERSION;
        info.extraInfo = new BackupJobInfo.ExtraInfo();
        info.extraInfo.token = "token";
        BackupJobInfo.ExtraInfo.NetworkAddrss addr = new BackupJobInfo.ExtraInfo.NetworkAddrss();
        addr.ip = "127.0.0.1";
        addr.port = 8040;
        info.extraInfo.beNetworkMap.put(1L, addr);
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        for (BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
            partInfo.version = V2;
            for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                // the manifest root of each tablet, and every tablet has a decomposed digest in its manifest
                idxInfo.manifestRootArray = Lists.newArrayList();
                StringBuilder present = new StringBuilder();
                for (BackupTabletInfo tablet : idxInfo.sortedTabletInfoList) {
                    idxInfo.manifestRootArray.add("m" + tablet.id);
                    present.append('1');
                    info.tabletBeMap.put(tablet.id, 1L);
                    info.tabletSnapshotPathMap.put(tablet.id, "/snapshot/ss");
                }
                idxInfo.prefixDigestPresent = present.toString();
            }
        }
        return info;
    }

    private RestoreJob prepareIncrementalJob(String level) {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = newJob(incrementalJobInfo(), level);
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        return job;
    }

    private static TFinishTaskRequest prefixReport(String verdict) {
        TFinishTaskRequest request = okReport("cc33", SIG, 1);
        request.getLogicalDigest().setPrefixVerdict(verdict);
        return request;
    }

    private void reportPrefix(RestoreJob job, List<RestoreDigestTask> tasks, Map<Long, String> verdictOfPartition) {
        for (RestoreDigestTask task : tasks) {
            String verdict = verdictOfPartition.getOrDefault(task.getPartitionId(), "OK");
            Assertions.assertTrue(job.finishRestoreDigestTask(task, prefixReport(verdict)));
        }
    }

    private RestoreReuseJudge.Input incrementalInput(CheckLevel level) {
        RestoreReuseJudge.Input in = input(level);
        in.backupPartition.version = V2;
        in.jobInfo = incrementalJobInfo();
        in.backupTable = in.jobInfo.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME);
        in.backupPartition = in.backupTable.getPartInfo(CatalogMocker.TEST_PARTITION1_NAME);
        in.incrementalEnabled = true;
        return in;
    }

    @Test
    public void testIncrementalConditions() {
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.FULL)));
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(incrementalInput(CheckLevel.SAMPLE)));
        // the plain chain rejects it: the versions differ
        Assertions.assertNotNull(RestoreReuseJudge.firstReject(incrementalInput(CheckLevel.FULL)));

        RestoreReuseJudge.Input in = incrementalInput(CheckLevel.FULL);
        in.incrementalEnabled = false;
        Assertions.assertEquals("INCREMENTAL_DISABLED", RestoreReuseJudge.firstRejectIncremental(in));

        in = incrementalInput(CheckLevel.OFF);
        Assertions.assertEquals("INCREMENTAL_LEVEL_OFF", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.DISABLE);
        Assertions.assertEquals("INCREMENTAL_LEVEL_DISABLE", RestoreReuseJudge.firstRejectIncremental(in));

        in = incrementalInput(CheckLevel.FULL);
        in.atomicRestore = true;
        Assertions.assertEquals("ATOMIC_RESTORE", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        in.allowLoad = true;
        Assertions.assertEquals("ALLOW_LOAD", RestoreReuseJudge.firstRejectIncremental(in));

        // the same version, or the local partition is ahead
        in = incrementalInput(CheckLevel.FULL);
        in.backupPartition.version = V1;
        Assertions.assertEquals("INCREMENTAL_SAME_VERSION", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        in.backupPartition.version = V1 - 1;
        Assertions.assertEquals("INCREMENTAL_LOCAL_AHEAD", RestoreReuseJudge.firstRejectIncremental(in));

        // no relation at all
        in = incrementalInput(CheckLevel.FULL);
        p1().setRestoreLineage(null);
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstRejectIncremental(in));
        p1().setRestoreLineage(lineage(selfBackupJobInfo(), p1()));
        // another source partition
        in = incrementalInput(CheckLevel.FULL);
        in.jobInfo.dbId = in.jobInfo.dbId + 1;
        Assertions.assertEquals("L0_LINEAGE_MISMATCH", RestoreReuseJudge.firstRejectIncremental(in));
        // the commit seq goes backwards
        in = incrementalInput(CheckLevel.FULL);
        in.srcCommitSeq = COMMIT_SEQ - 1;
        Assertions.assertEquals("L0_COMMIT_SEQ_MISMATCH", RestoreReuseJudge.firstRejectIncremental(in));

        // the model: duplicate and unique (merge-on-read and merge-on-write) are candidates, aggregate is not
        in = incrementalInput(CheckLevel.FULL);
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        Assertions.assertEquals("AGGREGATE_TABLE", RestoreReuseJudge.firstRejectIncremental(in));
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        Assertions.assertFalse(tbl2.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
        Assertions.assertNull(RestoreReuseJudge.checkIncrementalModel(in));
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        // the digest of a merge-on-write table is of the version 2
        digestAlgo = 2;
        in = incrementalInput(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
        Assertions.assertNull(RestoreReuseJudge.checkIncrementalModel(in));
        // the other conditions still apply to them
        in.incrementalEnabled = false;
        Assertions.assertEquals("INCREMENTAL_DISABLED", RestoreReuseJudge.firstRejectIncremental(in));
        in.incrementalEnabled = true;
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        in.jobInfo.manifestVersion = null;
        Assertions.assertEquals("NO_MANIFEST", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);

        // the backup must have the manifest and the decomposed digest of every tablet
        in = incrementalInput(CheckLevel.FULL);
        in.jobInfo.manifestVersion = null;
        Assertions.assertEquals("NO_MANIFEST", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        BackupIndexInfo p1Idx = in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId()));
        // only some tablets have no decomposed digest in the manifest
        p1Idx.prefixDigestPresent = "0" + p1Idx.prefixDigestPresent.substring(1);
        Assertions.assertEquals("NO_PREFIX_DIGEST", RestoreReuseJudge.firstRejectIncremental(in));
        // a backup of the manifest version 1 has the root of the file in the job info
        in = incrementalInput(CheckLevel.FULL);
        p1Idx = in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId()));
        in.jobInfo.manifestVersion = BackupJobInfo.MANIFEST_VERSION_V1;
        p1Idx.prefixDigestPresent = null;
        Assertions.assertEquals("NO_PREFIX_DIGEST", RestoreReuseJudge.firstRejectIncremental(in));
        p1Idx.prefixDigestRootArray = Lists.newArrayList();
        for (int i = 0; i < p1Idx.sortedTabletInfoList.size(); i++) {
            p1Idx.prefixDigestRootArray.add("p" + p1Idx.sortedTabletInfoList.get(i).id);
        }
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
        p1Idx.prefixDigestRootArray.set(0, "");
        Assertions.assertEquals("NO_PREFIX_DIGEST", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId()))
                .manifestRootArray.set(0, "");
        Assertions.assertEquals("NO_MANIFEST", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        in.backupPartition.getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId())).clearLogicalDigests();
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstRejectIncremental(in));

        // small partition, unhealthy replica
        in = incrementalInput(CheckLevel.FULL);
        in.minPartitionBytes = 1000000;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        Replica replica = p1().getBaseIndex().getTablets().get(0).getReplicas().get(0);
        replica.updateVersionForRestore(V1 - 1);
        Assertions.assertEquals("REPLICA_UNHEALTHY", RestoreReuseJudge.firstRejectIncremental(in));
        replica.updateVersionForRestore(V1);

        // the relation flag is restored, the plain chain still looks at the versions
        in = incrementalInput(CheckLevel.FULL);
        RestoreReuseJudge.firstRejectIncremental(in);
        Assertions.assertFalse(in.relationOnly);
    }

    @Test
    public void testCompareIncrementalTablet() {
        LogicalDigestInfo ok = LogicalDigestInfo.of(1, SIG, "aa");
        ok.prefixVerdict = "OK";
        Assertions.assertNull(RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(ok, ok)));
        LogicalDigestInfo bad = LogicalDigestInfo.of(1, SIG, "aa");
        bad.prefixVerdict = "NOT_BOUNDARY";
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_NOT_BOUNDARY,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(ok, bad)));
        bad.prefixVerdict = "MISMATCH";
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(ok, bad)));
        bad.prefixVerdict = "SCHEMA_MISMATCH";
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_SCHEMA_MISMATCH,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(bad, ok)));
        bad.prefixVerdict = "ERROR";
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_PREFIX_ERROR,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(ok, bad)));
        // an old backend: no verdict
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(LogicalDigestInfo.of(1, SIG, "aa"))));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList(
                        LogicalDigestInfo.none(LogicalDigestInfo.REASON_ERROR))));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_DIGEST_ERROR,
                RestoreReuseJudge.compareIncrementalTablet(Lists.newArrayList()));
    }

    @Test
    public void testSwitchOffKeepsTheBehaviorOfALaggingPartition() {
        // the backup is ahead, but the switch is off: no digest task, everything is downloaded as before
        Config.enable_restore_incremental_append = false;
        RestoreJob job = newJob(incrementalJobInfo(), "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof SnapshotTask
                && ((SnapshotTask) t).isRestoreIncremental()));
        Assertions.assertTrue(job.getReuseResult() == null || job.getReuseResult().getDecisions().isEmpty());
        Assertions.assertEquals(2, versionInfo(job).size());
        // reuse is off too: also nothing
        tbl2.setState(OlapTableState.NORMAL);
        Config.enable_restore_incremental_append = true;
        Config.enable_restore_partition_reuse = false;
        submitted.clear();
        job = newJob(incrementalJobInfo(), "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
    }

    @Test
    public void testPrefixSourceOfABackupOfManifestVersion1() throws Exception {
        // the backup of the previous version: the decomposed digest is next to the manifest, not in it, and the job
        // info has its SHA-256 for each tablet
        Config.enable_restore_incremental_append = true;
        BackupJobInfo info = incrementalJobInfo();
        info.manifestVersion = BackupJobInfo.MANIFEST_VERSION_V1;
        for (BackupOlapTableInfo tblInfo : info.backupOlapTableObjects.values()) {
            for (BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
                for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                    idxInfo.prefixDigestPresent = null;
                    idxInfo.prefixDigestRootArray = Lists.newArrayList();
                    for (BackupTabletInfo tablet : idxInfo.sortedTabletInfoList) {
                        idxInfo.prefixDigestRootArray.add("p" + tablet.id);
                    }
                }
            }
        }
        RestoreJob job = newJob(info, "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertNotNull(task.getPrefixSource());
            // the root of the file, which is not the manifest root
            Assertions.assertEquals("p" + task.getTabletId(), task.getPrefixSource().getRoot());
            Assertions.assertFalse(task.getPrefixSource().isSetRootIsManifest());
            Assertions.assertFalse(task.toThrift().getPrefixSource().isSetRootIsManifest());
        }
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getIncrementalPartitions());
    }

    @Test
    public void testRemoteSnapshotOfThePrefixSourceHasTheSchemaHashOfTheBackupIndex() throws Exception {
        // the path of the snapshot of a tablet of the backup, on the backend that keeps it, has the schema hash of the
        // index of the backup, whatever the local one is
        Config.enable_restore_incremental_append = true;
        BackupJobInfo info = incrementalJobInfo();
        for (BackupOlapTableInfo tblInfo : info.backupOlapTableObjects.values()) {
            for (BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
                for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                    idxInfo.schemaHash = 424242;
                }
            }
        }
        RestoreJob job = newJob(info, "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertNotEquals(424242, task.getSchemaHash());
            Assertions.assertEquals(String.format("/snapshot/ss/%d/424242", task.getTabletId()),
                    task.getPrefixSource().getRemoteTabletSnapshot().getRemoteSnapshotPath());
        }
    }

    @Test
    public void testIncrementalFlowToCommit() throws Exception {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            // the digest is compared at the local version, with the decomposed digest of the backup
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertNotNull(task.getPrefixSource());
            Assertions.assertEquals(V2, task.getPrefixSource().getEndVersion());
            // the backup has the decomposed digest in its manifest, the backend locates it by the manifest root
            Assertions.assertEquals("m" + task.getTabletId(), task.getPrefixSource().getRoot());
            Assertions.assertTrue(task.getPrefixSource().isRootIsManifest());
            Assertions.assertTrue(task.getPrefixSource().isSetRemoteTabletSnapshot());
            Assertions.assertTrue(task.toThrift().isSetPrefixSource());
        }
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());

        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(0, result.getKeptPartitions());
        Assertions.assertEquals(2, result.getIncrementalPartitions());
        Assertions.assertEquals(0, result.getDownloadedPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.incremental);
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(V1, decision.version);
            Assertions.assertEquals(V2, decision.targetVersion);
            Assertions.assertEquals(RestoreReuseResult.INCREMENTAL_VERIFIED, decision.reason);
        }
        assertIncrementalLocalBytes(job, result);
        // the partitions are still restored: version info, file mapping, and the lineage is invalidated
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertEquals(V2, versionInfo(job).get(tbl2.getId(), p1().getId()));
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), fileMapping(job).getMapping().size());
        Assertions.assertNull(p1().getRestoreLineage());
        // the snapshot is an empty dir to download the increment into
        List<SnapshotTask> snapshotTasks = submitted.stream().filter(t -> t instanceof SnapshotTask)
                .map(t -> (SnapshotTask) t).collect(Collectors.toList());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), snapshotTasks.size());
        Assertions.assertTrue(snapshotTasks.stream().allMatch(SnapshotTask::isRestoreIncremental));
        Assertions.assertTrue(snapshotTasks.get(0).toThrift().isRestoreIncremental());
        for (SnapshotTask task : snapshotTasks) {
            TFinishTaskRequest report = new TFinishTaskRequest();
            report.setTaskStatus(new TStatus(TStatusCode.OK));
            report.setSnapshotPath("/path/snapshot");
            Assertions.assertTrue(job.finishTabletSnapshotTask(task, report));
        }

        // the download asks for the increment (V1, V2] of every tablet
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        List<DownloadTask> downloads = submitted.stream().filter(t -> t instanceof DownloadTask)
                .map(t -> (DownloadTask) t).collect(Collectors.toList());
        int remotes = 0;
        for (DownloadTask download : downloads) {
            for (TRemoteTabletSnapshot remote : download.getRemoteTabletSnapshots()) {
                Assertions.assertTrue(remote.isSetIncremental());
                Assertions.assertEquals(V1, remote.getIncremental().getBaseVersion());
                Assertions.assertEquals(V2, remote.getIncremental().getEndVersion());
                Assertions.assertTrue(remote.isSetManifestRoot());
                remotes++;
            }
        }
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), remotes);

        // the move appends instead of replacing
        submitted.clear();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        List<DirMoveTask> moves = submitted.stream().filter(t -> t instanceof DirMoveTask)
                .map(t -> (DirMoveTask) t).collect(Collectors.toList());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), moves.size());
        for (DirMoveTask move : moves) {
            Assertions.assertEquals(V1, move.getIncrementalRange().getBaseVersion());
            Assertions.assertEquals(V2, move.getIncrementalRange().getEndVersion());
            Assertions.assertTrue(move.toThrift().isSetIncremental());
            // the non atomic restore does not load from a local source: no evidence is judged by the backend
            Assertions.assertFalse(move.isLocalSourceLoaded());
            Assertions.assertFalse(move.toThrift().isSetLocalSourceLoaded());
        }

        // persisted and replayed
        RestoreJob replayed = writeAndRead(job);
        Assertions.assertEquals(2, replayed.getReuseResult().getIncrementalPartitions());
        Assertions.assertEquals(V2, replayed.getReuseResult().getIncrementalDecisions().get(0).targetVersion);

        // commit: the backup version, as a whole download, and the lineage of this restore
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            Assertions.assertEquals(V2, part.getVisibleVersion());
            Assertions.assertEquals(V2, part.getRestoreLineage().getSrcVersion());
            for (Replica replica : part.getBaseIndex().getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(V2, replica.getVersion());
            }
        }
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        // observable
        String estimate = job.getFullInfo().stream().filter(x -> x.contains("incremental_partitions"))
                .findFirst().orElse("");
        Assertions.assertTrue(estimate.contains("\"incremental_partitions\":2"), estimate);
        Assertions.assertTrue(job.getReuseResult().toString().contains("INCREMENTAL_VERIFIED"));
    }

    @Test
    public void testIncrementalFailuresDownloadThePartition() {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, String> verdicts = Maps.newHashMap();
        verdicts.put(p2().getId(), "NOT_BOUNDARY");
        reportPrefix(job, tasks, verdicts);
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getIncrementalPartitions());
        Assertions.assertNotNull(result.getIncremental(tbl2.getId(), p1().getId()));
        Assertions.assertNull(result.getIncremental(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(1, result.getDownloadedPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.partitionId == p2().getId()) {
                Assertions.assertFalse(decision.incremental);
                Assertions.assertFalse(decision.kept);
                Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_NOT_BOUNDARY, decision.reason);
                Assertions.assertEquals(V2, decision.version);
            }
        }
        // p2 is a plain download: its snapshot is a real snapshot
        for (AgentTask task : submitted) {
            if (task instanceof SnapshotTask) {
                Assertions.assertEquals(task.getPartitionId() == p1().getId(),
                        ((SnapshotTask) task).isRestoreIncremental());
            }
        }
    }

    // Merge-on-read and merge-on-write tables are candidates of the incremental append. For merge-on-read the
    // backup holds whole digests at its most recent boundaries only: a local version outside them is reported as
    // NOT_BOUNDARY by the BE, and that partition is downloaded whole.
    @Test
    public void testMergeOnReadTableIsAnIncrementalCandidate() {
        assertUniqueTableIsACandidate(false);
    }

    @Test
    public void testMergeOnWriteTableIsAnIncrementalCandidate() {
        assertUniqueTableIsACandidate(true);
    }

    private void assertUniqueTableIsACandidate(boolean mow) {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(mow);
        digestAlgo = mow ? 2 : 1;
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(2, tasks.stream().map(RestoreDigestTask::getPartitionId).distinct().count());
        Map<Long, String> verdicts = Maps.newHashMap();
        verdicts.put(p2().getId(), "NOT_BOUNDARY");
        reportPrefix(job, tasks, verdicts);
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        String what = mow ? "mow" : "mor";
        Assertions.assertEquals(1, result.getIncrementalPartitions(), what);
        Assertions.assertNotNull(result.getIncremental(tbl2.getId(), p1().getId()), what);
        Assertions.assertNull(result.getIncremental(tbl2.getId(), p2().getId()), what);
        Assertions.assertEquals(1, result.getDownloadedPartitions(), what);
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            if (decision.partitionId == p2().getId()) {
                Assertions.assertFalse(decision.incremental, what);
                Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_NOT_BOUNDARY, decision.reason, what);
            }
        }
    }

    private void assertWholeDownloadFor(String verdict) {
        RestoreJob other = prepareIncrementalJob("full");
        toVerifying(other);
        for (RestoreDigestTask task : newDigestTasks()) {
            TFinishTaskRequest report = verdict == null ? failedReport() : prefixReport(verdict);
            other.finishRestoreDigestTask(task, report);
        }
        waitDigests(other);
        Assertions.assertEquals(0, other.getReuseResult().getIncrementalPartitions(), String.valueOf(verdict));
        Assertions.assertEquals(2, other.getReuseResult().getDownloadedPartitions(), String.valueOf(verdict));
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof SnapshotTask
                && ((SnapshotTask) t).isRestoreIncremental()));
    }

    @Test
    public void testIncrementalMismatchDownloads() {
        assertWholeDownloadFor("MISMATCH");
    }

    @Test
    public void testIncrementalErrorDownloads() {
        assertWholeDownloadFor("ERROR");
    }

    @Test
    public void testIncrementalSchemaMismatchDownloads() {
        assertWholeDownloadFor("SCHEMA_MISMATCH");
    }

    @Test
    public void testIncrementalFailedTaskDownloads() {
        assertWholeDownloadFor(null);
    }

    @Test
    public void testIncrementalIsVerifiedEvenInTheSampleLevel() {
        Config.restore_reuse_sample_ratio = 0.0;
        RestoreJob job = prepareIncrementalJob("sample");
        toVerifying(job);
        // all partitions are digested, the sample does not apply to the increments
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), newDigestTasks().size());
    }

    @Test
    public void testIncrementalRecheckBeforeCommit() {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        reportPrefix(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getIncrementalPartitions());
        // a write that should never happen
        p1().updateVersionForRestore(V1 + 1);
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("changed from " + V1 + " to " + (V1 + 1)), st.getErrMsg());
        Assertions.assertTrue(st.getErrMsg().contains("appending the increment"), st.getErrMsg());
        // before any tablet is moved
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DirMoveTask));
    }

    @Test
    public void testIncrementalCancelWhileVerifyingChangesNothingLocal() {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        newDigestTasks();
        job.cancel();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
    }

    @Test
    public void testIncrementalDownloadStatsAreObservable() {
        RestoreDownloadStats stats = new RestoreDownloadStats();
        org.apache.doris.thrift.TDownloadStats reported = new org.apache.doris.thrift.TDownloadStats();
        reported.setDownloadedFiles(4);
        reported.setDownloadedBytes(400);
        reported.setTabletsIncremental(2);
        reported.setIncrementalFiles(4);
        reported.setIncrementalBytes(400);
        stats.add(reported, 2);
        Assertions.assertEquals(400, stats.getIncrementalBytes());
        Assertions.assertEquals(2, stats.getIncrementalTablets());
        String json = stats.toJson(2, 0);
        Assertions.assertTrue(json.contains("\"incremental_tablets\":2"), json);
        Assertions.assertTrue(json.contains("\"incremental_bytes\":400"), json);
        // off: unchanged output for the jobs without an increment
        Assertions.assertFalse(new RestoreDownloadStats().toJson(0, 0).contains("incremental"));
    }

    // ---------------------------------------------------------------------------------------------
    // atomic restore: the partitions of the table being replaced are the source of the data
    // ---------------------------------------------------------------------------------------------

    // The backup kept on local: where the snapshot of every tablet is, for the download.
    private BackupJobInfo localBackupJobInfo() {
        BackupJobInfo info = selfBackupJobInfo();
        info.extraInfo = new BackupJobInfo.ExtraInfo();
        info.extraInfo.token = "token";
        BackupJobInfo.ExtraInfo.NetworkAddrss addr = new BackupJobInfo.ExtraInfo.NetworkAddrss();
        addr.ip = "127.0.0.1";
        addr.port = 8040;
        info.extraInfo.beNetworkMap.put(1L, addr);
        for (BackupPartitionInfo partInfo : info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).partitions.values()) {
            for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                for (BackupTabletInfo tablet : idxInfo.sortedTabletInfoList) {
                    info.tabletBeMap.put(tablet.id, 1L);
                    info.tabletSnapshotPathMap.put(tablet.id, "/snapshot/ss");
                }
            }
        }
        return info;
    }

    // the backup meta of test_tbl2 with the partitions at the version
    private BackupMeta backupMetaAt(long version) {
        OlapTable remoteTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        for (Partition part : remoteTbl.getPartitions()) {
            part.updateVersionForRestore(version);
        }
        return new BackupMeta(Lists.newArrayList(remoteTbl), Lists.<Resource>newArrayList());
    }

    private RestoreJob newAtomicJob(BackupJobInfo info, String level) {
        long version = info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).partitions.values().iterator().next()
                .version;
        RestoreJob job = new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false,
                true /* atomic */, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMetaAt(version));
        job.setReuseCheckLevel(level);
        return job;
    }

    private RestoreJob prepareAtomicJob(BackupJobInfo info, String level) {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = newAtomicJob(info, level);
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.CREATING, job.getState());
        return job;
    }

    // the staging table of an atomic restore, registered under the temp name
    private OlapTable staging(RestoreJob job) {
        List<org.apache.doris.catalog.Table> restored = Deencapsulation.getField(job, "restoredTbls");
        Assertions.assertEquals(1, restored.size());
        return (OlapTable) restored.get(0);
    }

    private static List<SnapshotTask> snapshotTasks(List<AgentTask> tasks) {
        return tasks.stream().filter(t -> t instanceof SnapshotTask).map(t -> (SnapshotTask) t)
                .collect(Collectors.toList());
    }

    private static List<Long> tabletIds(Partition part) {
        List<Long> ids = Lists.newArrayList();
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                ids.add(tablet.getId());
            }
        }
        return ids;
    }

    // The report of a snapshot task: what it made from the local tablet.
    private static TFinishTaskRequest snapshotReport(SnapshotTask task, long linkedBytes, long copiedBytes) {
        TFinishTaskRequest report = new TFinishTaskRequest();
        report.setTaskStatus(new TStatus(TStatusCode.OK));
        report.setSnapshotPath("/path/snapshot/" + task.getTabletId());
        if (task.isRestoreLocalSource()) {
            TDownloadStats stats = new TDownloadStats();
            stats.setLocalSourceTablets(1);
            stats.setLocalSourceLinkedFiles(linkedBytes > 0 ? 2 : 0);
            stats.setLocalSourceLinkedBytes(linkedBytes);
            stats.setLocalSourceCopiedFiles(copiedBytes > 0 ? 3 : 0);
            stats.setLocalSourceCopiedBytes(copiedBytes);
            report.setDownloadStats(stats);
        }
        return report;
    }

    // Finish the snapshot tasks, each reporting what it made from the local tablet.
    private void finishSnapshots(RestoreJob job, List<SnapshotTask> tasks, long linkedBytes, long copiedBytes) {
        for (SnapshotTask task : tasks) {
            Assertions.assertTrue(job.finishTabletSnapshotTask(task, snapshotReport(task, linkedBytes, copiedBytes)));
        }
    }

    @Test
    public void testAtomicRestoreIsNotReusedByDefault() {
        Config.enable_restore_atomic_reuse = false;
        RestoreJob job = newAtomicJob(selfBackupJobInfo(), "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Deencapsulation.invoke(job, "allReplicasCreated");
        // no candidate, no digest task: straight to the snapshots, which are as before
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertNull(job.getReuseResult());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertFalse(snapshots.isEmpty());
        for (SnapshotTask task : snapshots) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreIncremental());
            Assertions.assertFalse(task.toThrift().isSetVersion());
            // the base tablet is still used by the download, as before
            Assertions.assertTrue(task.toThrift().isSetRefTabletId());
        }
        // with the switch off the judge still says why
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.atomicRestore = true;
        Assertions.assertEquals("ATOMIC_RESTORE", RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.ATOMIC_RESTORE,
                RestoreReuseShadowStats.checkUnsupported(true, tbl2, p1()));
        Assertions.assertFalse(job.getFullInfo().toString().contains("kept_atomic"));
    }

    @Test
    public void testAtomicCandidatesAreThePartitionsOfTheTableBeingReplaced() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        OlapTable stagingTbl = staging(job);
        Assertions.assertNotEquals(tbl2.getId(), stagingTbl.getId());
        // the table being replaced is not touched: not in the RESTORE state, no lineage change
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertNotNull(p2().getRestoreLineage());
        // nothing is registered as an overwritten partition
        Assertions.assertTrue(versionInfo(job).isEmpty());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result.getRejected().isEmpty(), result.getRejected().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // one digest task for each replica of the table being replaced, at the version of the backup
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertEquals(tbl2.getId(), task.getTableId());
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertTrue(tabletIds(p1()).contains(task.getTabletId())
                    || tabletIds(p2()).contains(task.getTabletId()));
        }
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof SnapshotTask));
    }

    @Test
    public void testAtomicKeepFlowToCommit() throws Exception {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        OlapTable stagingTbl = staging(job);
        Partition stagingP1 = stagingTbl.getPartition(p1().getName());
        Partition stagingP2 = stagingTbl.getPartition(p2().getName());
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());

        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(2, result.getKeptAtomicPartitions());
        Assertions.assertEquals(0, result.getIncrementalPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.kept);
            Assertions.assertTrue(decision.atomic);
            // the decision is about the table being replaced, the tasks work on the staging table
            Assertions.assertEquals(tbl2.getId(), decision.tableId);
            Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId);
            Partition local = tbl2.getPartition(decision.partitionId);
            Assertions.assertEquals(stagingTbl.getPartition(local.getName()).getId(), decision.stagingPartitionId);
            Assertions.assertEquals(V1, decision.version);
            Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason);
        }
        Assertions.assertNotNull(result.getKept(stagingTbl.getId(), stagingP1.getId()));
        Assertions.assertNull(result.getKept(tbl2.getId(), p1().getId()));
        // the lineage of the table being replaced is not invalidated (the table is dropped when replaced)
        Assertions.assertNotNull(p1().getRestoreLineage());

        // the snapshot tasks of the staging tablets are made from the local tablets at the version of the backup
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(stagingP1) + replicasOf(stagingP2), snapshots.size());
        List<Long> localTablets = Lists.newArrayList(tabletIds(p1()));
        localTablets.addAll(tabletIds(p2()));
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreIncremental());
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertEquals(stagingTbl.getId(), task.getTableId());
            org.apache.doris.thrift.TSnapshotRequest request = task.toThrift();
            Assertions.assertTrue(request.isRestoreLocalSource());
            Assertions.assertEquals(V1, request.getVersion());
            Assertions.assertTrue(localTablets.contains(request.getRefTabletId()));
            Assertions.assertNotEquals(task.getTabletId(), request.getRefTabletId());
        }
        finishSnapshots(job, snapshots, 1000, 0);

        // nothing is downloaded
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, job.getState());
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DownloadTask), submitted.toString());
        Deencapsulation.invoke(job, "waitingAllDownloadFinished");
        Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());

        // the move of every staging tablet loads its snapshot as it is
        submitted.clear();
        job.commit();
        List<DirMoveTask> moves = submitted.stream().filter(t -> t instanceof DirMoveTask)
                .map(t -> (DirMoveTask) t).collect(Collectors.toList());
        Assertions.assertEquals(replicasOf(stagingP1) + replicasOf(stagingP2), moves.size());
        for (DirMoveTask move : moves) {
            Assertions.assertNull(move.getIncrementalRange());
        }

        // observable: the partitions kept, and the local bytes by the snapshots
        String download = job.getFullInfo().stream().filter(x -> x.contains("atomic_local")).findFirst().orElse("");
        long snapshotsMade = snapshots.size();
        Assertions.assertTrue(download.contains("\"local_tablets\":" + snapshotsMade), download);
        Assertions.assertTrue(download.contains("\"linked_bytes\":" + 1000 * snapshotsMade), download);
        Assertions.assertTrue(download.contains("\"copied_bytes\":0"), download);
        Assertions.assertTrue(download.contains("\"kept_atomic_bytes\":" + result.getKeptAtomicBytesAllReplicas()),
                download);
        Assertions.assertTrue(result.getKeptAtomicBytesAllReplicas() > 0);
        // the tablets are not counted as downloaded: every replica to download is reported
        Assertions.assertTrue(download.contains("\"not_reported\":0"), download);
        String estimate = job.getFullInfo().stream().filter(x -> x.contains("kept_atomic\"")).findFirst().orElse("");
        Assertions.assertTrue(estimate.contains("\"kept_atomic\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"incremental_atomic\":0"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_partitions\":2"), estimate);

        // persisted: the decisions with the staging ids, and the counts of the local snapshots
        RestoreJob replayed = writeAndRead(job);
        RestoreReuseResult.Decision kept = replayed.getReuseResult().getKept(stagingTbl.getId(), stagingP1.getId());
        Assertions.assertNotNull(kept);
        Assertions.assertTrue(kept.atomic);
        Assertions.assertEquals(tbl2.getId(), kept.tableId);
        Assertions.assertEquals(p1().getId(), kept.partitionId);
        Assertions.assertEquals(result.getKeptAtomicBytesAllReplicas(),
                replayed.getReuseResult().getKeptAtomicBytesAllReplicas());
        Assertions.assertEquals(snapshotsMade, replayed.getDownloadStats().getLocalSourceTablets());
        Assertions.assertEquals(1000 * snapshotsMade, replayed.getDownloadStats().getLocalSourceLinkedBytes());

        // the commit replaces the table, which is the staging one at the version of the backup
        for (DirMoveTask move : moves) {
            TFinishTaskRequest report = new TFinishTaskRequest();
            report.setTaskStatus(new TStatus(TStatusCode.OK));
            Assertions.assertTrue(job.finishDirMoveTask(move, report));
        }
        // an admin operation on a replica of the local p1 after it was judged: the staging p1 has its data
        PartitionStateToken.taint(p1());
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable replaced = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(stagingTbl.getId(), replaced.getId());
        Assertions.assertEquals(OlapTableState.NORMAL, replaced.getState());
        for (Partition part : replaced.getPartitions()) {
            Assertions.assertEquals(V1, part.getVisibleVersion());
            Assertions.assertEquals(V1, part.getRestoreLineage().getSrcVersion());
            for (Replica replica : part.getBaseIndex().getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(V1, replica.getVersion());
            }
        }
        Assertions.assertTrue(PartitionStateToken.isTainted(replaced.getPartition(stagingP1.getId())));
        Assertions.assertFalse(PartitionStateToken.isTainted(replaced.getPartition(stagingP2.getId())));
        Assertions.assertEquals(RestoreJobState.FINISHED, job.getState());
    }

    @Test
    public void testAtomicDigestMismatchDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(localBackupJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        // one replica of p2 differs
        for (RestoreDigestTask task : tasks) {
            if (task.getPartitionId() == p2().getId()) {
                faulty.put(task.getSignature(), okReport("ff99", SIG, 1));
                break;
            }
        }
        reportAll(job, tasks, faulty);
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertEquals(1, result.getDownloadedPartitions());
        OlapTable stagingTbl = staging(job);
        Assertions.assertNotNull(result.getKept(stagingTbl.getId(), stagingTbl.getPartition(p1().getName()).getId()));
        Assertions.assertNull(result.getKept(stagingTbl.getId(), stagingTbl.getPartition(p2().getName()).getId()));
        // p2 is a plain restore of the staging partition, as it is without partition level reuse
        for (SnapshotTask task : snapshotTasks(submitted)) {
            boolean ofP1 = task.getPartitionId() == stagingTbl.getPartition(p1().getName()).getId();
            Assertions.assertEquals(ofP1, task.isRestoreLocalSource());
            Assertions.assertEquals(ofP1, task.getVersion() == V1);
            Assertions.assertTrue(task.toThrift().isSetRefTabletId());
        }
        finishSnapshots(job, snapshotTasks(submitted), 0, 500);
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        // only p2 is downloaded
        List<DownloadTask> downloads = submitted.stream().filter(t -> t instanceof DownloadTask)
                .map(t -> (DownloadTask) t).collect(Collectors.toList());
        Assertions.assertFalse(downloads.isEmpty());
        int remotes = 0;
        for (DownloadTask download : downloads) {
            for (TRemoteTabletSnapshot remote : download.getRemoteTabletSnapshots()) {
                Assertions.assertTrue(tabletIds(stagingTbl.getPartition(p2().getName()))
                        .contains(remote.getLocalTabletId()));
                remotes++;
            }
        }
        Assertions.assertEquals(replicasOf(stagingTbl.getPartition(p2().getName())), remotes);
        // the copied bytes are counted apart
        String download = job.getFullInfo().stream().filter(x -> x.contains("atomic_local")).findFirst().orElse("");
        Assertions.assertTrue(download.contains("\"linked_bytes\":0"), download);
        Assertions.assertTrue(download.contains("\"copied_bytes\":" + 500 * replicasOf(p1())), download);
    }

    // The table being replaced stays NORMAL during an atomic restore: its replicas are repaired and balanced as usual.
    // The staging replicas are bound to them, and the snapshot task of a staging replica reads the local tablet on its
    // backend. A partition that is not bound as it was when the decisions are fixed is downloaded as it is without
    // the reuse, and the other one keeps its data.
    private void assertOnlyP1IsDownloadedWhenTheBindingChanged(RestoreJob job) {
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        OlapTable stagingTbl = staging(job);
        Partition stagingP1 = stagingTbl.getPartition(p1().getName());
        Partition stagingP2 = stagingTbl.getPartition(p2().getName());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptAtomicPartitions());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Assertions.assertNull(result.getKept(stagingTbl.getId(), stagingP1.getId()));
        Assertions.assertNotNull(result.getKept(stagingTbl.getId(), stagingP2.getId()));
        Assertions.assertEquals(Sets.newHashSet(stagingP2.getId()), job.getLocalSourceStagingPartitions());
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(stagingP1) + replicasOf(stagingP2), snapshots.size());
        for (SnapshotTask task : snapshots) {
            boolean ofP2 = task.getPartitionId() == stagingP2.getId();
            Assertions.assertEquals(ofP2, task.isRestoreLocalSource());
            Assertions.assertEquals(ofP2, task.getVersion() == V1);
        }
    }

    // a replica of p1 on another backend, healthy at the version of the backup
    private Replica newReplicaOfP1(long backendId) {
        return new Replica(90000000L + backendId, backendId, ReplicaState.NORMAL, V1,
                tbl2.getSchemaHashByIndexId(p1().getBaseIndex().getId()));
    }

    @Test
    public void testAtomicDeletedReplicaWhileVerifyingDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        // a replica of p1 is dropped after the digests are computed: the others are healthy
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        tablet.deleteReplica(tablet.getReplicas().get(2));
        assertOnlyP1IsDownloadedWhenTheBindingChanged(job);
    }

    @Test
    public void testAtomicMigratedReplicaWhileVerifyingDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        // a replica of p1 is moved to another backend, where it is healthy at the version of the backup: the
        // backend of the first staging replica has no local tablet to read any more
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        tablet.deleteReplica(tablet.getReplicas().get(0));
        tablet.addReplica(newReplicaOfP1(CatalogMocker.BACKEND3_ID + 1), true);
        Assertions.assertEquals(3, tablet.getReplicas().size());
        assertOnlyP1IsDownloadedWhenTheBindingChanged(job);
    }

    @Test
    public void testAtomicAddedReplicaWhileVerifyingDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        // a healthy replica is added to p1: the staging replicas are bound to the replicas it had
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        tablet.addReplica(newReplicaOfP1(CatalogMocker.BACKEND3_ID + 1), true);
        Assertions.assertEquals(4, tablet.getReplicas().size());
        assertOnlyP1IsDownloadedWhenTheBindingChanged(job);
    }

    @Test
    public void testAtomicTabletWithoutReplicaWhileVerifyingDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        for (Replica replica : Lists.newArrayList(tablet.getReplicas())) {
            tablet.deleteReplica(replica);
        }
        assertOnlyP1IsDownloadedWhenTheBindingChanged(job);
    }

    @Test
    public void testAtomicNotBoundIsDownloaded() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        OlapTable stagingTbl = staging(job);
        // the binding of the tablets as the job made it
        Map<Long, RestoreJob.TabletRef> bases = Maps.newHashMap();
        for (Partition part : stagingTbl.getPartitions()) {
            Partition local = tbl2.getPartition(part.getName());
            for (MaterializedIndex stagingIdx : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                MaterializedIndex localIdx = stagingIdx.getId() == stagingTbl.getBaseIndexId() ? local.getBaseIndex()
                        : local.getIndex(tbl2.getIndexIdByName(stagingTbl.getIndexNameById(stagingIdx.getId())));
                for (int i = 0; i < stagingIdx.getTablets().size(); i++) {
                    bases.put(stagingIdx.getTablets().get(i).getId(), new RestoreJob.TabletRef(
                            localIdx.getTablets().get(i).getId(), 1));
                }
            }
        }
        Assertions.assertNull(RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        Assertions.assertNull(RestoreJob.checkAtomicBinding(tbl2, p2(), stagingTbl, bases));

        // a staging tablet without a base tablet
        Tablet stagingTablet = stagingTbl.getPartition(p1().getName()).getBaseIndex().getTablets().get(0);
        RestoreJob.TabletRef ref = bases.remove(stagingTablet.getId());
        Assertions.assertEquals("ATOMIC_NOT_BOUND_TABLET", RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        Assertions.assertNull(RestoreJob.checkAtomicBinding(tbl2, p2(), stagingTbl, bases));
        // a base tablet that is another one
        bases.put(stagingTablet.getId(), new RestoreJob.TabletRef(ref.tabletId + 1, 1));
        Assertions.assertEquals("ATOMIC_NOT_BOUND_TABLET", RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        bases.put(stagingTablet.getId(), ref);
        Assertions.assertNull(RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));

        // the replicas are not on the same backends
        Replica stagingReplica = stagingTablet.getReplicas().get(0);
        long backend = stagingReplica.getBackendIdWithoutException();
        stagingReplica.setBackendId(backend + 100);
        Assertions.assertEquals("ATOMIC_NOT_BOUND_REPLICA", RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        // the order matters: the replica of the same position
        stagingReplica.setBackendId(stagingTablet.getReplicas().get(1).getBackendIdWithoutException());
        Assertions.assertEquals("ATOMIC_NOT_BOUND_REPLICA", RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        stagingReplica.setBackendId(backend);
        Assertions.assertNull(RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        // a different number of replicas
        Replica removed = stagingTablet.getReplicas().get(2);
        stagingTablet.deleteReplica(removed);
        Assertions.assertEquals("ATOMIC_NOT_BOUND_REPLICA", RestoreJob.checkAtomicBinding(tbl2, p1(), stagingTbl, bases));
        stagingTablet.addReplica(removed, true);

        // no staging partition of the name
        String p2Name = p2().getName();
        p2().setName("p2_renamed");
        Assertions.assertEquals("ATOMIC_NOT_BOUND_PARTITION", RestoreJob.checkAtomicBinding(tbl2, p2(), stagingTbl, bases));
        p2().setName(p2Name);

        // the job: a table that is not bound (schema changed) is not a candidate, the judge says why
        job.selectReuseCandidates(db, Maps.newHashMap(), bases);
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get("ATOMIC_NOT_BOUND_TABLE"));
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        Map<String, OlapTable> bound = Maps.newHashMap();
        bound.put(CatalogMocker.TEST_TBL2_NAME, stagingTbl);
        bases.remove(stagingTablet.getId());
        job.selectReuseCandidates(db, bound, bases);
        Assertions.assertEquals(1L, (long) job.getReuseResult().getRejected().get("ATOMIC_NOT_BOUND_TABLET"));
    }

    @Test
    public void testAtomicConditions() {
        Config.enable_restore_atomic_reuse = true;
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        tbl2.setState(OlapTableState.NORMAL);
        in.atomicRestore = true;
        // the table of the backup, which the tablet meta of the table being replaced is compared with
        in.backupOlapTable = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        // the table being replaced is not forbidden to write
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.allowLoad = true;
        Assertions.assertEquals("ALLOW_LOAD", RestoreReuseJudge.firstReject(in));
        in.allowLoad = false;
        in.atomicReject = "ATOMIC_NOT_BOUND_REPLICA";
        Assertions.assertEquals("ATOMIC_NOT_BOUND_REPLICA", RestoreReuseJudge.firstReject(in));
        in.atomicReject = null;
        tbl2.setState(OlapTableState.SCHEMA_CHANGE);
        Assertions.assertEquals("TABLE_STATE_SCHEMA_CHANGE", RestoreReuseJudge.firstReject(in));
        tbl2.setState(OlapTableState.NORMAL);
        // the other conditions are the same
        p1().setRestoreLineage(null);
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        p1().setRestoreLineage(lineage(in.jobInfo, p1()));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.NONE,
                RestoreReuseShadowStats.checkUnsupported(true, tbl2, p1()));
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        Assertions.assertEquals("AGGREGATE_TABLE", RestoreReuseJudge.firstReject(in));
    }

    // The input of an atomic restore: the table being replaced is not forbidden to write, and the table of the backup
    // is a copy of it, which the test may change.
    private OlapTable atomicBackupOf(RestoreReuseJudge.Input in) {
        Config.enable_restore_atomic_reuse = true;
        tbl2.setState(OlapTableState.NORMAL);
        in.atomicRestore = true;
        in.backupOlapTable = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        return in.backupOlapTable;
    }

    // The table properties that land in the meta of a tablet are a condition of every chain of an atomic restore: a
    // kept tablet is loaded from the local one, which has the meta of the table being replaced, and the table after the
    // restore is the table of the backup. They are compared one by one in RestoreTokenReuseTest.
    @Test
    public void testAtomicTabletMetaIsAConditionOfEveryChain() {
        // the same as those of the table being replaced: nothing is rejected
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        atomicBackupOf(in);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in = incrementalInput(CheckLevel.FULL);
        atomicBackupOf(in);
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));

        // the digest chain: after the lineage and the supported cases, before the digests
        in = input(CheckLevel.FULL);
        atomicBackupOf(in).setCompactionPolicy("time_series");
        Assertions.assertEquals("TABLET_META_COMPACTION", RestoreReuseJudge.firstReject(in));
        in.cloudMode = true;
        Assertions.assertEquals("CLOUD_MODE", RestoreReuseJudge.firstReject(in));
        in.cloudMode = false;
        p1().setRestoreLineage(null);
        Assertions.assertEquals("L0_NO_LINEAGE", RestoreReuseJudge.firstReject(in));
        p1().setRestoreLineage(lineage(in.jobInfo, p1()));
        in.backupPartition.indexes.values().iterator().next().clearLogicalDigests();
        Assertions.assertEquals("TABLET_META_COMPACTION", RestoreReuseJudge.firstReject(in));
        in = input(CheckLevel.FULL);
        atomicBackupOf(in);
        in.backupPartition.indexes.values().iterator().next().clearLogicalDigests();
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstReject(in));

        // the incremental chain
        in = incrementalInput(CheckLevel.FULL);
        atomicBackupOf(in).setIsInMemory(true);
        Assertions.assertEquals("TABLET_META_IN_MEMORY", RestoreReuseJudge.firstRejectIncremental(in));
        in.jobInfo.manifestVersion = null;
        Assertions.assertEquals("TABLET_META_IN_MEMORY", RestoreReuseJudge.firstRejectIncremental(in));
        in = incrementalInput(CheckLevel.FULL);
        atomicBackupOf(in);
        in.jobInfo.manifestVersion = null;
        Assertions.assertEquals("NO_MANIFEST", RestoreReuseJudge.firstRejectIncremental(in));

        // the table of the backup is not known
        in = input(CheckLevel.FULL);
        atomicBackupOf(in);
        in.backupOlapTable = null;
        Assertions.assertEquals("TABLET_META_UNKNOWN", RestoreReuseJudge.firstReject(in));
        in = incrementalInput(CheckLevel.FULL);
        atomicBackupOf(in);
        in.backupOlapTable = null;
        Assertions.assertEquals("TABLET_META_UNKNOWN", RestoreReuseJudge.firstRejectIncremental(in));
    }

    // A non-atomic restore keeps the table that is restored into: a kept tablet has the meta of that table, which is
    // the table after the restore, so the table of the backup is not looked at.
    @Test
    public void testNonAtomicRestoreDoesNotCompareTheTabletMeta() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.backupOlapTable = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        in.backupOlapTable.setIsInMemory(true);
        in.backupOlapTable.setCompactionPolicy("time_series");
        Assertions.assertNull(RestoreReuseJudge.checkTabletMeta(in));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.backupOlapTable = null;
        Assertions.assertNull(RestoreReuseJudge.checkTabletMeta(in));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in = incrementalInput(CheckLevel.FULL);
        in.backupOlapTable = null;
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
    }

    // The table signature of the atomic binding has the name, the type and the columns of an index of the table, not
    // its id and properties, which a digest does not have either.
    @Test
    public void testAtomicTabletMetaComparesTheIndexesOfTheTable() {
        Map<String, String> parser = Maps.newHashMap();
        parser.put("parser", "english");
        tbl2.setIndexes(Lists.newArrayList(new Index(70001L, "idx_k1", Lists.newArrayList("k1"),
                IndexType.INVERTED, parser, null)));
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        OlapTable backup = atomicBackupOf(in);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        // another id
        backup.setIndexes(Lists.newArrayList(new Index(70002L, "idx_k1", Lists.newArrayList("k1"),
                IndexType.INVERTED, parser, null)));
        Assertions.assertEquals("TABLET_META_TABLE_INDEX", RestoreReuseJudge.firstReject(in));
        // other properties
        Map<String, String> chinese = Maps.newHashMap();
        chinese.put("parser", "chinese");
        backup.setIndexes(Lists.newArrayList(new Index(70001L, "idx_k1", Lists.newArrayList("k1"),
                IndexType.INVERTED, chinese, null)));
        Assertions.assertEquals("TABLET_META_TABLE_INDEX", RestoreReuseJudge.firstReject(in));
        // no index
        backup.setIndexes(Lists.newArrayList());
        Assertions.assertEquals("TABLET_META_TABLE_INDEX", RestoreReuseJudge.firstReject(in));
        backup.setIndexes(Lists.newArrayList(new Index(70001L, "idx_k1", Lists.newArrayList("k1"),
                IndexType.INVERTED, parser, null)));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
    }

    private MaterializedIndexMeta baseMeta(OlapTable table) {
        return table.getIndexMetaByIndexId(table.getBaseIndexId());
    }

    private static void setSchemaIds(MaterializedIndexMeta meta, int schemaVersion, int maxColUniqueId) {
        meta.setSchemaVersion(schemaVersion);
        meta.setMaxColUniqueId(maxColUniqueId);
    }

    private RestoreReuseJudge.Input chainInput(boolean incremental) {
        return incremental ? incrementalInput(CheckLevel.FULL) : input(CheckLevel.FULL);
    }

    // the first reason of the digest chain, or of the incremental one
    private static String firstRejectOfChain(RestoreReuseJudge.Input in, boolean incremental) {
        return incremental ? RestoreReuseJudge.firstRejectIncremental(in) : RestoreReuseJudge.firstReject(in);
    }

    // The reason that an atomic restore rejects p1, by the digest chain or the incremental one, if the schema version
    // and the max column unique id of the base index are the first two ids on the table being replaced, and the
    // other two on the table of the backup. Null if p1 is a candidate.
    private String rejectBySchemaIds(boolean incremental, int localVersion, int localMaxUniqueId, int backupVersion,
            int backupMaxUniqueId) {
        RestoreReuseJudge.Input in = chainInput(incremental);
        OlapTable backup = atomicBackupOf(in);
        setSchemaIds(baseMeta(tbl2), localVersion, localMaxUniqueId);
        setSchemaIds(baseMeta(backup), backupVersion, backupMaxUniqueId);
        return firstRejectOfChain(in, incremental);
    }

    // The rowsets of a kept tablet are the local ones, with the schema they were written with, and the table after the
    // restore is the table of the backup, whose index meta the next schema change goes on from. So the schema version
    // and the max column unique id of the local index must not be above those of the backup, see
    // RestoreReuseJudge#firstSchemaDifference. Below and equal are kept: the equal ones are a table restored from its
    // own backup, or the one that had the same columns added and dropped on both sides, in the same order (CCR).
    @Test
    public void testAtomicSchemaIdsOfTheLocalDataMustNotBeAheadOfTheBackup() {
        for (boolean incremental : new boolean[] {false, true}) {
            // as the mocked tables have them
            Assertions.assertNull(rejectBySchemaIds(incremental, 0, -1, 0, -1));
            // the same after the same add and drop of a column on both sides
            Assertions.assertNull(rejectBySchemaIds(incremental, 2, 8, 2, 8));
            // the local one is behind (the backup went through more schema changes): kept
            Assertions.assertNull(rejectBySchemaIds(incremental, 1, 8, 3, 8));
            Assertions.assertNull(rejectBySchemaIds(incremental, 2, 7, 2, 9));
            Assertions.assertNull(rejectBySchemaIds(incremental, 1, 7, 3, 9));
            // the local schema version is ahead, which the compaction of a rowset of it with the later ones would
            // take the schema of
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION,
                    rejectBySchemaIds(incremental, 2, 8, 0, 8));
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION,
                    rejectBySchemaIds(incremental, 3, 7, 2, 9));
            // the local max column unique id is ahead: a new column of the table of the backup may get the id of a
            // column that the local files still have
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_MAX_COL_UNIQUE_ID,
                    rejectBySchemaIds(incremental, 2, 9, 2, 8));
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_MAX_COL_UNIQUE_ID,
                    rejectBySchemaIds(incremental, 1, 8, 3, 7));
            // both: the first of them is the reason
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION,
                    rejectBySchemaIds(incremental, 4, 9, 2, 8));
        }
    }

    // Each index has its own schema version and max column unique id.
    @Test
    public void testAtomicSchemaIdsAreComparedForEveryIndex() {
        for (boolean incremental : new boolean[] {false, true}) {
            RestoreReuseJudge.Input in = chainInput(incremental);
            OlapTable backup = atomicBackupOf(in);
            MaterializedIndexMeta localRollup = tbl2.getIndexMetaByIndexId(CatalogMocker.TEST_ROLLUP_ID);
            MaterializedIndexMeta backupRollup = backup.getIndexMetaByIndexId(CatalogMocker.TEST_ROLLUP_ID);
            // the base index is ahead of the backup, the rollup index is not
            setSchemaIds(baseMeta(tbl2), 2, 2);
            setSchemaIds(baseMeta(backup), 1, 1);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION, firstRejectOfChain(in, incremental));
            // the base index is the same, the rollup index is ahead
            setSchemaIds(baseMeta(backup), 2, 2);
            setSchemaIds(localRollup, 5, 3);
            setSchemaIds(backupRollup, 4, 3);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION, firstRejectOfChain(in, incremental));
            setSchemaIds(backupRollup, 5, 2);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_MAX_COL_UNIQUE_ID,
                    firstRejectOfChain(in, incremental));
            // the rollup index is the same or behind
            setSchemaIds(backupRollup, 5, 3);
            Assertions.assertNull(firstRejectOfChain(in, incremental));
            setSchemaIds(backupRollup, 6, 4);
            Assertions.assertNull(firstRejectOfChain(in, incremental));
        }
    }

    // The files name a column by its unique id: a column with another one on the table of the backup is read as the
    // default value, though the digest of the local data is that of the backup. The digest chain has no comparison of
    // the columns (the token chain has one, see testTokenNeedsTheSameStructure).
    @Test
    public void testAtomicColumnUniqueIdsMustBeTheSame() {
        for (boolean incremental : new boolean[] {false, true}) {
            RestoreReuseJudge.Input in = chainInput(incremental);
            OlapTable backup = atomicBackupOf(in);
            Assertions.assertNull(firstRejectOfChain(in, incremental));
            // a column of the base index
            backup.getBaseSchema().get(2).setUniqueId(12345);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_UNIQUE_ID,
                    firstRejectOfChain(in, incremental));
            backup.getBaseSchema().get(2).setUniqueId(tbl2.getBaseSchema().get(2).getUniqueId());
            Assertions.assertNull(firstRejectOfChain(in, incremental));
            // a column of the rollup index
            backup.getSchemaByIndexId(CatalogMocker.TEST_ROLLUP_ID, true).get(1).setUniqueId(777);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_UNIQUE_ID,
                    firstRejectOfChain(in, incremental));
        }
    }

    // The atomic binding compares the table signature, which has the names and the columns of the indexes, but the
    // schema ids are read from the index meta of the table of the backup, which may lack the index, its meta, or some
    // columns that the binding found. That is a reason to reject the partition, as every other difference is, and not
    // an exception: the exception clears the candidates of the whole job (RestoreJob#selectReuseCandidates).
    @Test
    public void testAtomicIndexMetaThatCanNotBeComparedIsRejectedWithAReason() {
        for (boolean incremental : new boolean[] {false, true}) {
            // the table of the backup has no index of the name of the rollup of the table being replaced
            RestoreReuseJudge.Input in = chainInput(incremental);
            OlapTable backup = atomicBackupOf(in);
            Assertions.assertNull(firstRejectOfChain(in, incremental));
            Assertions.assertTrue(backup.deleteIndexInfo(CatalogMocker.TEST_ROLLUP_NAME));
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_INDEX_UNKNOWN, firstRejectOfChain(in, incremental));
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_INDEX_UNKNOWN, RestoreReuseJudge.checkTabletMeta(in));

            // the index is named, and its meta is not there
            in = chainInput(incremental);
            backup = atomicBackupOf(in);
            Map<Long, MaterializedIndexMeta> backupMetas = Deencapsulation.getField(backup, "indexIdToMeta");
            Assertions.assertNotNull(backupMetas.remove(CatalogMocker.TEST_ROLLUP_ID));
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_INDEX_UNKNOWN, firstRejectOfChain(in, incremental));

            // the meta of the index of the table being replaced is not there
            in = chainInput(incremental);
            atomicBackupOf(in);
            Map<Long, MaterializedIndexMeta> localMetas = Deencapsulation.getField(tbl2, "indexIdToMeta");
            MaterializedIndexMeta localRollup = localMetas.remove(CatalogMocker.TEST_ROLLUP_ID);
            Assertions.assertNotNull(localRollup);
            try {
                Assertions.assertEquals(RestoreReuseJudge.TABLET_META_INDEX_UNKNOWN,
                        firstRejectOfChain(in, incremental));
            } finally {
                localMetas.put(CatalogMocker.TEST_ROLLUP_ID, localRollup);
            }

            // the index has another number of columns: the first ids are the same, the files are not
            in = chainInput(incremental);
            backup = atomicBackupOf(in);
            List<Column> backupColumns = baseMeta(backup).getSchema();
            backupColumns.remove(backupColumns.size() - 1);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_COUNT, firstRejectOfChain(in, incremental));
            in = chainInput(incremental);
            backup = atomicBackupOf(in);
            List<Column> rollupColumns = backup.getIndexMetaByIndexId(CatalogMocker.TEST_ROLLUP_ID).getSchema();
            rollupColumns.remove(rollupColumns.size() - 1);
            Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_COUNT, firstRejectOfChain(in, incremental));
        }
    }

    // The job: the table of the backup that the schema ids are read from lacks an index of the table being replaced.
    // The binding passed (it is that of the staging table, which the restore made), so both partitions are
    // rejected by the judge, with the reason counted; the selection is not thrown away with the result of the others.
    @Test
    public void testAtomicIndexMetaThatCanNotBeComparedDoesNotClearTheSelectionOfTheJob() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        Assertions.assertNotNull(job.getReuseResult());
        Map<String, OlapTable> bound = Maps.newHashMap();
        bound.put(CatalogMocker.TEST_TBL2_NAME, staging(job));
        Map<Long, RestoreJob.TabletRef> bases = Deencapsulation.getField(job, "atomicTabletBases");
        Assertions.assertFalse(bases.isEmpty());

        // the table of the backup, as the job captured it, but without the rollup index
        Map<String, RestoreJob.BackupStamps> stamps = Deencapsulation.getField(job, "backupStamps");
        RestoreJob.BackupStamps tableStamps = stamps.get(CatalogMocker.TEST_TBL2_NAME);
        OlapTable backup = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        Assertions.assertTrue(backup.deleteIndexInfo(CatalogMocker.TEST_ROLLUP_NAME));
        tableStamps.table = backup;

        job.selectReuseCandidates(db, bound, bases);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertNotNull(result, "the exception of the judge cleared the selection of the whole job");
        Assertions.assertEquals(2L, (long) result.getRejected().get(RestoreReuseJudge.TABLET_META_INDEX_UNKNOWN));
        Assertions.assertEquals(1, result.getRejected().size(), result.getRejected().toString());
        Assertions.assertTrue(result.getDecisions().isEmpty());
    }

    // The keys type, and whether the unique keys are merged on write, are in the meta of a tablet and decide how its
    // rowsets are read and compacted (the delete bitmap of a merge-on-write table), but neither is in the table
    // signature of the atomic binding, and the digest is that of the logical rows. A unique merge-on-read table and a
    // unique merge-on-write one (or an aggregate one whose value columns are all REPLACE, as unique ones are in the
    // signature) are bound and have the same digest, so the kept tablet would be read by the table of the other model.
    @Test
    public void testAtomicTableModelMustBeTheSame() {
        for (boolean incremental : new boolean[] {false, true}) {
            // unique merge-on-read and merge-on-write: each of them is reused by itself, and not by the other
            for (boolean localMow : new boolean[] {false, true}) {
                String what = (incremental ? "incremental" : "digest") + ", local merge-on-write " + localMow;
                Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
                tbl2.setEnableUniqueKeyMergeOnWrite(localMow);
                digestAlgo = localMow ? 2 : 1;
                RestoreReuseJudge.Input in = chainInput(incremental);
                OlapTable backup = atomicBackupOf(in);
                Assertions.assertNull(firstRejectOfChain(in, incremental), what);
                backup.setEnableUniqueKeyMergeOnWrite(!localMow);
                Assertions.assertEquals("TABLET_META_MERGE_ON_WRITE", firstRejectOfChain(in, incremental), what);
                backup.setEnableUniqueKeyMergeOnWrite(localMow);
                Assertions.assertNull(firstRejectOfChain(in, incremental), what);
            }

            // the keys type: the model of the backup is not that of the table being replaced
            String what = incremental ? "incremental" : "digest";
            Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
            tbl2.setEnableUniqueKeyMergeOnWrite(false);
            digestAlgo = 1;
            RestoreReuseJudge.Input in = chainInput(incremental);
            OlapTable backup = atomicBackupOf(in);
            for (KeysType other : new KeysType[] {KeysType.DUP_KEYS, KeysType.AGG_KEYS}) {
                Deencapsulation.setField(backup, "keysType", other);
                Assertions.assertEquals("TABLET_META_KEYS_TYPE", firstRejectOfChain(in, incremental), what + other);
            }
            Deencapsulation.setField(backup, "keysType", KeysType.UNIQUE_KEYS);
            Assertions.assertNull(firstRejectOfChain(in, incremental), what);
            // the table being replaced is a duplicate one: the backup is a unique one, with the same columns
            Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
            Assertions.assertEquals("TABLET_META_KEYS_TYPE", firstRejectOfChain(in, incremental), what);
            backup.setEnableUniqueKeyMergeOnWrite(true);
            Assertions.assertEquals("TABLET_META_KEYS_TYPE", firstRejectOfChain(in, incremental), what);
        }
    }

    // The job: the table being replaced is ahead of the backup in the schema ids after the table of the backup was
    // copied, so no partition is a candidate, the reason is counted, and the snapshots are the usual ones.
    @Test
    public void testAtomicPartitionsAheadOfTheBackupInSchemaIdsAreNotCandidates() {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = newAtomicJob(selfBackupJobInfo(), "full");
        // a column is added and dropped on the table being replaced
        setSchemaIds(baseMeta(tbl2), 2, 8);
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertEquals(2L, (long) result.getRejected().get(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION));
        Assertions.assertEquals(1, result.getRejected().size(), result.getRejected().toString());
        Assertions.assertTrue(result.getDecisions().isEmpty());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertFalse(snapshots.isEmpty());
        for (SnapshotTask task : snapshots) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreIncremental());
        }
    }

    // A non-atomic restore keeps the index meta of the local table, which the local rowsets were written under, and
    // does not compare the schema ids: they can not be ahead of it.
    @Test
    public void testNonAtomicRestoreDoesNotCompareTheSchemaIds() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.backupOlapTable = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        setSchemaIds(baseMeta(tbl2), 5, 9);
        setSchemaIds(baseMeta(in.backupOlapTable), 0, 0);
        in.backupOlapTable.getBaseSchema().get(0).setUniqueId(12345);
        // they would be a reason, if they were compared
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION,
                RestoreReuseJudge.firstSchemaDifference(in));
        Assertions.assertNull(RestoreReuseJudge.checkTabletMeta(in));
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
    }

    // The unique id of a sub column is part of the schema of the files. The FE gives none to them (they are all -1),
    // so it never differs today, but sameColumn compares them, for the elements of an array, the key and the value of a
    // map, the fields of a struct, at any depth.
    @Test
    public void testSameColumnComparesTheUniqueIdsOfTheSubColumns() {
        Type nested = new ArrayType(Type.INT, true);
        Type[] types = new Type[] {
                new ArrayType(Type.INT, true),
                new MapType(Type.INT, nested, true, true),
                new StructType(new StructField("f1", Type.INT, null, true), new StructField("f2", nested, null, true))
        };
        for (Type type : types) {
            Column local = new Column("c", type, true);
            Column backup = new Column("c", type, true);
            Assertions.assertTrue(RestoreReuseJudge.sameColumn(local, backup));
            // the column itself
            backup.setUniqueId(3);
            Assertions.assertFalse(RestoreReuseJudge.sameColumn(local, backup));
            local.setUniqueId(3);
            Assertions.assertTrue(RestoreReuseJudge.sameColumn(local, backup));
            // each sub column, and the sub columns of them
            assertSubColumnUniqueIds(local, backup, local.getChildren(), backup.getChildren());
        }
    }

    private static void assertSubColumnUniqueIds(Column local, Column backup, List<Column> localSubs,
            List<Column> backupSubs) {
        for (int i = 0; i < localSubs.size(); i++) {
            backupSubs.get(i).setUniqueId(7);
            Assertions.assertFalse(RestoreReuseJudge.sameColumn(local, backup));
            localSubs.get(i).setUniqueId(7);
            Assertions.assertTrue(RestoreReuseJudge.sameColumn(local, backup));
            assertSubColumnUniqueIds(local, backup, localSubs.get(i).getChildren(), backupSubs.get(i).getChildren());
        }
    }

    @Test
    public void testAtomicIncrementalFlow() throws Exception {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = prepareAtomicJob(incrementalJobInfo(), "full");
        OlapTable stagingTbl = staging(job);
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            // at the local version, of the table being replaced, with the decomposed digest of the backup
            Assertions.assertEquals(tbl2.getId(), task.getTableId());
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertEquals(V2, task.getPrefixSource().getEndVersion());
        }
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getIncrementalPartitions());
        Assertions.assertEquals(2, result.getIncrementalAtomicPartitions());
        Assertions.assertEquals(0, result.getKeptPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.incremental);
            Assertions.assertTrue(decision.atomic);
            Assertions.assertEquals(V1, decision.version);
            Assertions.assertEquals(V2, decision.targetVersion);
            Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId);
        }
        assertIncrementalLocalBytes(job, result);
        Partition stagingP1 = stagingTbl.getPartition(p1().getName());
        Assertions.assertNotNull(result.getIncremental(stagingTbl.getId(), stagingP1.getId()));
        Assertions.assertNull(result.getIncremental(tbl2.getId(), p1().getId()));

        // the snapshot loads the local data up to the local version, and leaves an empty dir for the increment
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), snapshots.size());
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertTrue(task.isRestoreIncremental());
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertTrue(task.toThrift().isSetRefTabletId());
        }
        finishSnapshots(job, snapshots, 700, 0);
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");

        // the download is the increment, of the staging tablets
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        int remotes = 0;
        for (AgentTask task : submitted) {
            if (task instanceof DownloadTask) {
                for (TRemoteTabletSnapshot remote : ((DownloadTask) task).getRemoteTabletSnapshots()) {
                    Assertions.assertEquals(V1, remote.getIncremental().getBaseVersion());
                    Assertions.assertEquals(V2, remote.getIncremental().getEndVersion());
                    remotes++;
                }
            }
        }
        Assertions.assertEquals(snapshots.size(), remotes);
        // the download resets its stats, not what the local snapshots made
        Assertions.assertEquals(snapshots.size(), job.getDownloadStats().getLocalSourceTablets());
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        submitted.clear();
        job.commit();
        List<DirMoveTask> moves = submitted.stream().filter(t -> t instanceof DirMoveTask)
                .map(t -> (DirMoveTask) t).collect(Collectors.toList());
        Assertions.assertEquals(snapshots.size(), moves.size());
        for (DirMoveTask move : moves) {
            Assertions.assertEquals(V1, move.getIncrementalRange().getBaseVersion());
            Assertions.assertEquals(V2, move.getIncrementalRange().getEndVersion());
        }
        String estimate = job.getFullInfo().stream().filter(x -> x.contains("kept_atomic\"")).findFirst().orElse("");
        Assertions.assertTrue(estimate.contains("\"incremental_atomic\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_atomic\":0"), estimate);
        Assertions.assertTrue(estimate.contains("\"incremental_partitions\":2"), estimate);
        RestoreJob replayed = writeAndRead(job);
        Assertions.assertEquals(2, replayed.getReuseResult().getIncrementalAtomicPartitions());
        // the versions of the table being replaced are checked, with the version of the proof
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable replaced = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(stagingTbl.getId(), replaced.getId());
        for (Partition part : replaced.getPartitions()) {
            Assertions.assertEquals(V2, part.getVisibleVersion());
            Assertions.assertEquals(V2, part.getRestoreLineage().getSrcVersion());
        }
    }

    @Test
    public void testAtomicWriteBeforeReplaceFailsAndTheTableIsNotReplaced() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        OlapTable stagingTbl = staging(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());

        // the check under the lock of the table being replaced
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        // a write: the version moved
        p1().updateVersionForRestore(V1 + 1);
        Status st = job.checkAtomicLocalVersions(tbl2);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("changed from " + V1 + " to " + (V1 + 1)), st.getErrMsg());
        p1().updateVersionForRestore(V1);
        // a load committed and not published yet
        p2().setNextVersion(V1 + 2);
        st = job.checkAtomicLocalVersions(tbl2);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains(p2().getName()), st.getErrMsg());
        p2().setNextVersion(V1 + 1);
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());

        // the commit: fails before any tablet is moved and before the tables are replaced
        p1().updateVersionForRestore(V1 + 1);
        submitted.clear();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DirMoveTask));
        st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        // the table being replaced is still the table of the name
        Assertions.assertEquals(tbl2.getId(), db.getTableNullable(CatalogMocker.TEST_TBL2_NAME).getId());
        Assertions.assertNotNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
        Assertions.assertEquals(stagingTbl.getId(), db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)).getId());
    }

    // Adds a second table to the atomic job: the table of the db (test_tbl) is the origin table, a table registered
    // under the temp name is its staging table, both with a local decision at the version of their partition.
    private OlapTable addSecondAtomicTable(RestoreJob job) {
        OlapTable originB = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Partition partB = originB.getPartitions().iterator().next();
        OlapTable stagingB = new OlapTable(originB.getId() + 7777,
                RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL_NAME), Lists.newArrayList(),
                KeysType.DUP_KEYS, originB.getPartitionInfo(), originB.getDefaultDistributionInfo());
        // the rename of the table looks up its base index by the name
        Map<String, Long> indexNameToId = Deencapsulation.getField(stagingB, "indexNameToId");
        indexNameToId.put(stagingB.getName(), stagingB.getId());
        db.registerTable(stagingB);
        BackupJobInfo info = Deencapsulation.getField(job, "jobInfo");
        info.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, new BackupOlapTableInfo());
        RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
        decision.tableId = originB.getId();
        decision.partitionId = partB.getId();
        decision.tableName = originB.getName();
        decision.partitionName = partB.getName();
        decision.version = partB.getVisibleVersion();
        decision.kept = true;
        decision.atomic = true;
        job.getReuseResult().addDecision(decision);
        return stagingB;
    }

    @Test
    public void testAtomicMultiTableCheckedBeforeAnyTableIsReplaced() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job);
        OlapTable originB = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Partition partB = originB.getPartitions().iterator().next();
        // a load of the second table is committed and not published yet: the version is the same, the next one moved
        partB.setNextVersion(partB.getVisibleVersion() + 2);

        Mockito.clearInvocations(env);
        Status st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains(partB.getName()), st.getErrMsg());
        // whatever the order of the tables, none of them is replaced or erased
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(originB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Assertions.assertSame(stagingA, db.getTableNullable(
                RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL2_NAME)));
        Assertions.assertSame(stagingB, db.getTableNullable(
                RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL_NAME)));
        Mockito.verify(env, Mockito.never()).onEraseOlapTable(Mockito.any(OlapTable.class), Mockito.anyBoolean());
        // the locks are released
        Assertions.assertFalse(tbl2.isWriteLockHeldByCurrentThread());
        Assertions.assertFalse(originB.isWriteLockHeldByCurrentThread());
    }

    @Test
    public void testAtomicMultiTableAllReplacedWhenAllChecked() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job);
        OlapTable originB = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);

        Mockito.clearInvocations(env);
        Status st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertSame(stagingA, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(stagingB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Assertions.assertNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(CatalogMocker.TEST_TBL2_NAME)));
        Mockito.verify(env).onEraseOlapTable(Mockito.same(tbl2), Mockito.eq(false));
        Mockito.verify(env).onEraseOlapTable(Mockito.same(originB), Mockito.eq(false));
        Assertions.assertFalse(tbl2.isWriteLockHeldByCurrentThread());
        Assertions.assertFalse(originB.isWriteLockHeldByCurrentThread());
    }

    @Test
    public void testAtomicCancelReleasesTheLocalSnapshotsAndKeepsTheTable() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        finishSnapshots(job, snapshots, 1000, 0);
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        submitted.clear();
        job.cancel();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        // every snapshot, the ones made from the local tablets too, is released
        List<ReleaseSnapshotTask> releases = submitted.stream().filter(t -> t instanceof ReleaseSnapshotTask)
                .map(t -> (ReleaseSnapshotTask) t).collect(Collectors.toList());
        Assertions.assertEquals(snapshots.size(), releases.size());
        // the table being replaced is as before, the staging table is gone
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertFalse(tbl2.isInAtomicRestore());
        Assertions.assertNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
    }

    @Test
    public void testAtomicCancelWhileVerifyingChangesNothing() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        newDigestTasks();
        job.cancel();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertNotNull(p1().getRestoreLineage());
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
    }

    @Test
    public void testLocalSourceStatsAreSummedAndJson() {
        RestoreDownloadStats stats = new RestoreDownloadStats();
        TDownloadStats a = new TDownloadStats();
        a.setLocalSourceTablets(2);
        a.setLocalSourceLoadedTablets(1);
        a.setLocalSourceLinkedFiles(5);
        a.setLocalSourceLinkedBytes(500);
        a.setLocalSourceCopiedFiles(1);
        a.setLocalSourceCopiedBytes(70);
        stats.addLocalSource(a);
        stats.addLocalSource(a);
        Assertions.assertEquals(4, stats.getLocalSourceTablets());
        Assertions.assertEquals(2, stats.getLocalSourceLoadedTablets());
        Assertions.assertEquals(1000, stats.getLocalSourceLinkedBytes());
        Assertions.assertEquals(140, stats.getLocalSourceCopiedBytes());
        RestoreDownloadStats next = new RestoreDownloadStats();
        next.carryLocalSource(stats);
        String json = next.toJson(0, 5000, 5000);
        Assertions.assertTrue(json.contains("\"kept_atomic_bytes\":5000"), json);
        Assertions.assertTrue(json.contains("\"copied_bytes\":140"), json);
        Assertions.assertTrue(json.contains("\"local_tablets\":4"), json);
        Assertions.assertTrue(json.contains("\"loaded_tablets\":2"), json);
        // untouched without an atomic restore
        Config.enable_restore_atomic_reuse = false;
        Assertions.assertFalse(new RestoreDownloadStats().toJson(0, 0).contains("atomic"));
    }

    // ---------------------------------------------------------------------------------------------
    // the protection of the staging partitions loaded from a local source, and the failure of the tasks
    // ---------------------------------------------------------------------------------------------

    private BackupHandler newHandler() {
        BackupHandler handler = new BackupHandler(env);
        Mockito.when(env.getBackupHandler()).thenReturn(handler);
        return handler;
    }

    // An atomic restore of the incremental backup, up to SNAPSHOTING: the staging partitions are loaded from the
    // local source and the snapshot tasks are sent.
    private RestoreJob atomicIncrementalJob(Map<Long, String> verdicts) {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = prepareAtomicJob(incrementalJobInfo(), "full");
        toVerifying(job);
        reportPrefix(job, newDigestTasks(), verdicts);
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        return job;
    }

    private Set<Long> stagingPartitionIds(RestoreJob job, Partition... locals) {
        OlapTable stagingTbl = staging(job);
        Set<Long> ids = Sets.newHashSet();
        for (Partition local : locals) {
            ids.add(stagingTbl.getPartition(local.getName()).getId());
        }
        return ids;
    }

    // To COMMITTING with the move tasks of the job (incremental appends), in AgentTaskQueue's place: `submitted`.
    private List<DirMoveTask> toCommitting(RestoreJob job) {
        finishSnapshots(job, snapshotTasks(submitted), 700, 0);
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        submitted.clear();
        job.commit();
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        return submitted.stream().filter(t -> t instanceof DirMoveTask).map(t -> (DirMoveTask) t)
                .collect(Collectors.toList());
    }

    private static TFinishTaskRequest failure(TStatusCode code, String msg) {
        TFinishTaskRequest request = new TFinishTaskRequest();
        TStatus status = new TStatus(code);
        status.setErrorMsgs(Lists.newArrayList(msg));
        request.setTaskStatus(status);
        return request;
    }

    // what MasterImpl does before it hands a failed task to the job
    private static void failed(AgentTask task, int times) {
        for (int i = 0; i < times; i++) {
            task.failed();
        }
    }

    @Test
    public void testLocalSourceStagingPartitionsAreBuiltBeforeTheSnapshotsAndClearedWhenFinished() {
        BackupHandler handler = newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        // the staging partitions of the 2 incremental partitions, not the partitions of the table being replaced
        Set<Long> expected = stagingPartitionIds(job, p1(), p2());
        Assertions.assertEquals(2, expected.size());
        Assertions.assertEquals(expected, job.getLocalSourceStagingPartitions());
        for (Long id : expected) {
            Assertions.assertTrue(job.isLocalSourceStagingPartition(id));
        }
        Assertions.assertFalse(job.isLocalSourceStagingPartition(p1().getId()));
        Assertions.assertTrue(handler.hasJobsWithLocalSource());
        Assertions.assertEquals(Sets.newHashSet(job.getJobId()), handler.getJobsWithLocalSource());
        // the set is immutable: it is only replaced as a whole
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> job.getLocalSourceStagingPartitions().clear());

        toCommitting(job);
        Assertions.assertEquals(expected, job.getLocalSourceStagingPartitions());
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testOnlyThePartitionsLoadedFromTheLocalSourceAreProtected() {
        BackupHandler handler = newHandler();
        // p2 is downloaded as a whole: its staging partition is a normal one
        Map<Long, String> verdicts = Maps.newHashMap();
        verdicts.put(p2().getId(), "NOT_BOUNDARY");
        RestoreJob job = atomicIncrementalJob(verdicts);
        Assertions.assertEquals(stagingPartitionIds(job, p1()), job.getLocalSourceStagingPartitions());
        Assertions.assertFalse(job.isLocalSourceStagingPartition(stagingPartitionIds(job, p2()).iterator().next()));
        Assertions.assertTrue(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testKeptAtomicPartitionsAreProtected() {
        BackupHandler handler = newHandler();
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertEquals(stagingPartitionIds(job, p1(), p2()), job.getLocalSourceStagingPartitions());
        Assertions.assertTrue(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testNothingIsProtectedWithoutLocalSourcePartitions() {
        BackupHandler handler = newHandler();
        // a plain atomic restore (no reuse)
        Config.enable_restore_atomic_reuse = false;
        RestoreJob job = newAtomicJob(selfBackupJobInfo(), "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
        // a non atomic restore which keeps a partition
        RestoreJob nonAtomic = prepareJob("full");
        toVerifying(nonAtomic);
        reportAll(nonAtomic, newDigestTasks(), Maps.newHashMap());
        waitDigests(nonAtomic);
        Assertions.assertEquals(2, nonAtomic.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(nonAtomic.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testCancelClearsTheProtection() {
        BackupHandler handler = newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        Assertions.assertTrue(handler.hasJobsWithLocalSource());
        job.cancel();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testReplayRebuildsTheProtectionOfARunningJobOnly() throws Exception {
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        Set<Long> expected = Sets.newHashSet(job.getLocalSourceStagingPartitions());
        // the edit log of the job entering DOWNLOAD / the image: the set is not persisted, it is rebuilt from the
        // decisions
        RestoreJob replayed = writeAndRead(job);
        Assertions.assertEquals(expected, replayed.getLocalSourceStagingPartitions());
        // the replayed object replaces the job in the handler: the handler follows the new object
        BackupHandler handler = newHandler();
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), job);
        handler.replayAddJob(replayed);
        Assertions.assertEquals(Sets.newHashSet(job.getJobId()), handler.getJobsWithLocalSource());
        Assertions.assertSame(replayed, handler.getJob(db.getId()));

        // finished: the same persisted decisions, but nothing is protected
        toCommitting(job);
        Assertions.assertTrue(job.allTabletCommitted(false).ok());
        RestoreJob finished = writeAndRead(job);
        Assertions.assertEquals(RestoreJobState.FINISHED, finished.getState());
        Assertions.assertFalse(finished.getReuseResult().getDecisions().isEmpty());
        Assertions.assertTrue(finished.getLocalSourceStagingPartitions().isEmpty());
        // and the replay of the finished state follows
        finished.setEnv(env);
        handler.replayAddJob(finished);
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    // the replicas of a staging partition as the BE reported them while the local source was loaded: lower than the
    // visible version, with the failed version set
    private void markReplicasBehind(OlapTable stagingTbl, Partition local, long behind, long failed) {
        Partition staging = stagingTbl.getPartition(local.getName());
        for (Tablet tablet : staging.getBaseIndex().getTablets()) {
            for (Replica replica : tablet.getReplicas()) {
                replica.adminUpdateVersionInfo(behind, failed, behind, System.currentTimeMillis());
                Assertions.assertEquals(behind, replica.getVersion());
                Assertions.assertEquals(failed, replica.getLastFailedVersion());
            }
        }
    }

    private void assertReplicasSettled(OlapTable tbl, Partition local, long version, boolean settled) {
        Partition part = tbl.getPartition(local.getName());
        for (Tablet tablet : part.getBaseIndex().getTablets()) {
            for (Replica replica : tablet.getReplicas()) {
                if (settled) {
                    Assertions.assertEquals(version, replica.getVersion());
                    Assertions.assertEquals(version, replica.getLastSuccessVersion());
                    Assertions.assertEquals(-1L, replica.getLastFailedVersion());
                } else {
                    Assertions.assertEquals(version - 1, replica.getVersion());
                    Assertions.assertEquals(version, replica.getLastFailedVersion());
                }
            }
        }
    }

    private void settleOnCommit(boolean isReplay) {
        // p2 is downloaded as a whole, p1 is appended from the local source
        Map<Long, String> verdicts = Maps.newHashMap();
        verdicts.put(p2().getId(), "NOT_BOUNDARY");
        RestoreJob job = atomicIncrementalJob(verdicts);
        OlapTable stagingTbl = staging(job);
        toCommitting(job);
        markReplicasBehind(stagingTbl, p1(), V2 - 1, V2);
        markReplicasBehind(stagingTbl, p2(), V2 - 1, V2);
        Status st = job.allTabletCommitted(isReplay);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable replaced = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(stagingTbl.getId(), replaced.getId());
        Assertions.assertEquals(V2, replaced.getPartition(p1().getName()).getVisibleVersion());
        assertReplicasSettled(replaced, p1(), V2, true);
        // the partition to download is not touched by the settle
        assertReplicasSettled(replaced, p2(), V2, false);
    }

    @Test
    public void testLocalSourceReplicasAreSettledAtCommit() {
        settleOnCommit(false);
    }

    @Test
    public void testLocalSourceReplicasAreSettledOnReplay() {
        settleOnCommit(true);
    }

    @Test
    public void testHandlerKeepsTheJobSetWhenTheObjectIsReplacedOrEvicted() throws Exception {
        BackupHandler handler = newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        Assertions.assertTrue(handler.getJobsWithLocalSource().contains(job.getJobId()));

        // the object is replaced by a deserialized one of the same job in a terminal state: no leak
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), job);
        RestoreJob copy = writeAndRead(job);
        Deencapsulation.setField(copy, "state", RestoreJobState.CANCELLED);
        Deencapsulation.setField(copy, "localSourceStagingPartitions", java.util.Collections.emptySet());
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), copy);
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
        // replaced by one which is still running: kept
        RestoreJob running = writeAndRead(job);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), running);
        Assertions.assertTrue(handler.getJobsWithLocalSource().contains(job.getJobId()));

        // evicted by the limit of the jobs of the database
        int origNum = Config.max_backup_restore_job_num_per_db;
        try {
            Config.max_backup_restore_job_num_per_db = 1;
            RestoreJob other = newJob(selfBackupJobInfo(), "full");
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", db.getId(), other);
            Assertions.assertFalse(handler.hasJobsWithLocalSource());
            Assertions.assertSame(other, handler.getJob(db.getId()));
        } finally {
            Config.max_backup_restore_job_num_per_db = origNum;
        }
    }

    @Test
    public void testTheMoveTasksCarryTheDigestOfTheBackup() {
        newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        // the local source snapshot tasks carry the job id
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertTrue(task.toThrift().isSetJobId());
            Assertions.assertEquals(job.getJobId(), task.toThrift().getJobId());
        }
        List<DirMoveTask> moves = toCommitting(job);
        Assertions.assertFalse(moves.isEmpty());
        for (DirMoveTask move : moves) {
            Assertions.assertNotNull(move.getBackupLogicalDigest());
            Assertions.assertTrue(move.toThrift().isSetBackupLogicalDigest());
            Assertions.assertEquals(SIG, move.toThrift().getBackupLogicalDigest().getSchemaSig());
            Assertions.assertEquals(1, move.toThrift().getBackupLogicalDigest().getAlgoVersion());
            Assertions.assertEquals("OK", move.toThrift().getBackupLogicalDigest().getStatusCode());
            Assertions.assertTrue(move.isLocalSourceLoaded());
            Assertions.assertTrue(move.toThrift().isLocalSourceLoaded());
            Assertions.assertEquals(job.getJobId(), move.toThrift().getJobId());
        }
    }

    @Test
    public void testNotRetryableErrorOfTheAppendCancelsAtOnce() {
        newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        List<DirMoveTask> moves = toCommitting(job);
        DirMoveTask move = moves.get(0);
        failed(move, 1);
        // the status message is wrapped by the backend: (host)[INTERNAL_ERROR][RESTORE_NOT_RETRYABLE] ...
        Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR,
                "(127.0.0.1)[INTERNAL_ERROR]" + RestoreJob.RESTORE_NOT_RETRYABLE + " no evidence")));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue(job.getStatus().getErrMsg().contains(RestoreJob.RESTORE_NOT_RETRYABLE),
                job.getStatus().getErrMsg());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
    }

    @Test
    public void testOtherErrorsOfTheAppendCancelAfterTheMaxRetry() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 3;
        try {
            RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
            DirMoveTask move = toCommitting(job).get(0);
            for (int i = 1; i <= 3; i++) {
                failed(move, 1);
                Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR, "boom")));
                Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState(), "failure " + i);
            }
            // a failure to obtain the locks is not counted: it is taken back
            failed(move, 1);
            Assertions.assertEquals(4, move.getFailedTimes());
            Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.OBTAIN_LOCK_FAILED, "locks")));
            Assertions.assertEquals(3, move.getFailedTimes());
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            // the 4th failure which counts
            failed(move, 1);
            Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR, "boom")));
            Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
            Assertions.assertTrue(job.getStatus().getErrMsg().contains("boom"), job.getStatus().getErrMsg());
        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    @Test
    public void testLocalSourceSnapshotFailuresCancelTheSameWay() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 2;
        try {
            RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
            List<SnapshotTask> snapshots = snapshotTasks(submitted);
            SnapshotTask task = snapshots.get(0);
            for (int i = 1; i <= 2; i++) {
                failed(task, 1);
                Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.INTERNAL_ERROR, "boom")));
                Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
            }
            failed(task, 1);
            Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.INTERNAL_ERROR, "boom")));
            Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());

            // the not retryable error of another task of another job: at once
            RestoreJob other = atomicIncrementalJob(Maps.newHashMap());
            SnapshotTask otherTask = snapshotTasks(submitted).get(0);
            failed(otherTask, 1);
            Assertions.assertFalse(other.finishTabletSnapshotTask(otherTask, failure(TStatusCode.INTERNAL_ERROR,
                    "[INTERNAL_ERROR]" + RestoreJob.RESTORE_NOT_RETRYABLE + " another job")));
            Assertions.assertEquals(RestoreJobState.CANCELLED, other.getState());
        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    @Test
    public void testTheFailureOfTheOtherTasksIsNotConverged() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 1;
        try {
            RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
            toCommitting(job);
            // a whole move (no incremental range), way over the limit and with the not retryable prefix: only
            // recorded, the task is resent by the normal flow, the job goes on
            DirMoveTask whole = new DirMoveTask(null, CatalogMocker.BACKEND1_ID, 777001L, job.getJobId(), db.getId(),
                    tbl2.getId(), p1().getId(), p1().getBaseIndex().getId(), tabletOf(p1()), "/path/snapshot", 1, true);
            Assertions.assertNull(whole.getIncrementalRange());
            failed(whole, 100);
            Assertions.assertFalse(job.finishDirMoveTask(whole, failure(TStatusCode.INTERNAL_ERROR, "boom")));
            Assertions.assertFalse(job.finishDirMoveTask(whole, failure(TStatusCode.INTERNAL_ERROR,
                    RestoreJob.RESTORE_NOT_RETRYABLE + " not for this task")));
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            Assertions.assertEquals(100, whole.getFailedTimes());

        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    @Test
    public void testAFailureAfterTheJobMovedOnIsIgnored() {
        newHandler();
        RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
        DirMoveTask move = toCommitting(job).get(0);
        // the move task of a job which is no longer COMMITTING (the late report of a task): not cancelled twice
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOADING);
        failed(move, 1);
        Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR,
                RestoreJob.RESTORE_NOT_RETRYABLE + " late")));
        Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
    }

    @Test
    public void testTheFailureOfAWholeSnapshotIsNotConverged() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 1;
        try {
            Config.enable_restore_atomic_reuse = false;
            RestoreJob plain = newAtomicJob(selfBackupJobInfo(), "full");
            Deencapsulation.invoke(plain, "checkAndPrepareMeta");
            Deencapsulation.invoke(plain, "allReplicasCreated");
            Assertions.assertEquals(RestoreJobState.SNAPSHOTING, plain.getState());
            SnapshotTask whole = snapshotTasks(submitted).get(0);
            Assertions.assertFalse(whole.isRestoreLocalSource());
            failed(whole, 100);
            Assertions.assertFalse(plain.finishTabletSnapshotTask(whole, failure(TStatusCode.INTERNAL_ERROR,
                    RestoreJob.RESTORE_NOT_RETRYABLE + " boom")));
            Assertions.assertEquals(RestoreJobState.SNAPSHOTING, plain.getState());
            Assertions.assertEquals(100, whole.getFailedTimes());
        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    @Test
    public void testTheFailureOfANonAtomicIncrementalAppendConvergesOnNotRetryableOnly() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 1;
        try {
            RestoreJob job = atomicIncrementalJob(Maps.newHashMap());
            toCommitting(job);
            // An incremental append of a tablet which was not loaded from a local source (non-atomic restore):
            // transient failures still retry without converging on max_retry, while an explicit
            // RESTORE_NOT_RETRYABLE from the backend cancels the job immediately instead of waiting until timeout.
            DirMoveTask append = new DirMoveTask(null, CatalogMocker.BACKEND1_ID, 777002L, job.getJobId(), db.getId(),
                    tbl2.getId(), p1().getId(), p1().getBaseIndex().getId(), tabletOf(p1()), "/path/snapshot", 1, true);
            append.setIncrementalRange(V1, V2);
            Assertions.assertFalse(append.isLocalSourceLoaded());
            failed(append, 100);
            Assertions.assertFalse(job.finishDirMoveTask(append, failure(TStatusCode.INTERNAL_ERROR, "transient")));
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());

            Assertions.assertFalse(job.finishDirMoveTask(append, failure(TStatusCode.INTERNAL_ERROR,
                    RestoreJob.RESTORE_NOT_RETRYABLE + " tablet version mismatch")));
            Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
            Assertions.assertTrue(job.getStatus().getErrMsg().contains("tablet version mismatch"),
                    job.getStatus().getErrMsg());
        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    // ---------------------------------------------------------------------------------------------
    // the capability of the nodes: a cluster with an old node downloads all the data
    // ---------------------------------------------------------------------------------------------

    private final List<Frontend> frontends = Lists.newArrayList();
    private final List<Backend> aliveBackends = Lists.newArrayList();

    private Frontend frontend(FrontendNodeType role, String host, int capability) {
        Frontend fe = new Frontend(role, host, host, 9010);
        fe.setRestoreReuseCapability(capability);
        frontends.add(fe);
        return fe;
    }

    private Backend backend(long id, int capability) {
        Backend be = new Backend(id, "be" + id, 9050);
        be.setRestoreReuseCapability(capability);
        be.setAlive(true);
        aliveBackends.add(be);
        return be;
    }

    // the cluster as the master (fe1) sees it
    private void mockCluster() {
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("fe1", 9010));
        Mockito.when(env.getFrontends(Mockito.any())).thenAnswer(inv -> {
            FrontendNodeType type = inv.getArgument(0);
            return frontends.stream().filter(fe -> type == null || fe.getRole() == type)
                    .collect(Collectors.toList());
        });
        Mockito.when(systemInfo.getAllClusterBackendsNoException()).thenAnswer(inv -> {
            Map<Long, Backend> map = Maps.newHashMap();
            for (Backend be : aliveBackends) {
                map.put(be.getId(), be);
            }
            return ImmutableMap.copyOf(map);
        });
    }

    @Test
    public void testAllNodesCapableReuses() {
        mockCluster();
        // the master itself has not been heard from (0), it is this build
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 3);
        backend(1, 3);
        backend(2, 3);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        Assertions.assertNull(RestoreJob.findNodeWithoutDigestCapability());
        RestoreJob job = prepareJob("full");
        assertReused(job);
    }

    // the candidates are decided by the digests of the replicas, the digest tasks are sent
    private void assertReused(RestoreJob job) {
        Assertions.assertEquals(2, job.getReuseShadowStats().getReusable());
        Assertions.assertEquals(0, job.getReuseShadowStats().getL0PassedButMixedVersions());
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
        toVerifying(job);
        Assertions.assertFalse(newDigestTasks().isEmpty());
    }

    // two frontends on one host: only the one with the port of this master is itself
    @Test
    public void testFrontendsOnTheSameHost() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        Frontend other = new Frontend(FrontendNodeType.FOLLOWER, "fe1_9011", "fe1", 9011);
        frontends.add(other);
        backend(1, 1);
        Assertions.assertNotNull(RestoreJob.findNodeWithoutReuseCapability());
        other.setRestoreReuseCapability(1);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
    }

    @Test
    public void testObserverDoesNotTakePart() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 3);
        frontend(FrontendNodeType.OBSERVER, "fe3", 0);
        backend(1, 3);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        assertReused(prepareJob("full"));
    }

    private void assertNotReused(RestoreJob job) {
        // the partitions are judged to be the same, but the job downloads all the data, for this reason
        RestoreReuseShadowStats estimate = job.getReuseShadowStats();
        Assertions.assertEquals(0, estimate.getReusable());
        Assertions.assertEquals(2, estimate.getL0PassedButMixedVersions());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result.getDecisions().isEmpty());
        Assertions.assertEquals(2L, (long) result.getRejected().get(RestoreJob.MIXED_VERSIONS));
        Assertions.assertEquals(0, result.getKeptPartitions());
        Assertions.assertTrue(job.toString().length() > 0);
        // the partitions are restored as before: the versions are set by the job, nothing is kept
        Assertions.assertFalse(versionInfo(job).isEmpty());
        // ReuseEstimate shows the reason
        Assertions.assertTrue(estimate.toJson(result).contains("\"mixed_versions\":2"), estimate.toJson(result));
        // no digest task is sent
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertTrue(newDigestTasks().isEmpty());
    }

    @Test
    public void testFollowerWithoutCapabilityDownloadsAll() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 1);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 0);
        backend(1, 1);
        Assertions.assertTrue(RestoreJob.findNodeWithoutReuseCapability().contains("fe2"));
        assertNotReused(prepareJob("full"));
    }

    @Test
    public void testBackendWithoutCapabilityDownloadsAll() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 1);
        backend(1, 1);
        backend(2, 0);
        Assertions.assertTrue(RestoreJob.findNodeWithoutReuseCapability().contains("be2"));
        assertNotReused(prepareJob("full"));
    }

    @Test
    public void testBeforeTheFirstHeartbeatIsNotCapable() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        // a backend just added to the master: its capability is not heard yet
        Backend be3 = new Backend(3, "be3", 9050);
        be3.setAlive(true);
        aliveBackends.add(be3);
        Assertions.assertTrue(RestoreJob.findNodeWithoutReuseCapability().contains("be3"));
        assertNotReused(prepareJob("full"));
    }

    // A reuse proved by the digest needs the capability 3 of every node, a keep by the state token only 1: a cluster in
    // a rolling upgrade from a version with the state token only keeps reusing by the latter.
    @Test
    public void testConstantsOfTheCapability() {
        Assertions.assertEquals(5, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Assertions.assertEquals(1, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        Assertions.assertEquals(3, RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        Assertions.assertEquals(4, RestoreJob.RESTORE_REUSE_CAPABILITY_BINLOG_GC_EPOCH);
        Assertions.assertEquals(5, RestoreJob.RESTORE_REUSE_CAPABILITY_CANCEL_BY_ID);
    }

    // ---------------------------------------------------------------------------------------------
    // atomic restore: the backends of the replicas of the table being replaced
    // ---------------------------------------------------------------------------------------------

    // The check of the nodes above skips the backends that are not alive, and is made once at the start of the job.
    // The snapshot task of the local source is sent to the backend of each replica of the table being replaced, so a
    // partition with a replica on a backend that is not alive, or is not of a version that knows the task, is
    // downloaded: when it is judged, and again when the decisions are fixed.

    // the backend of the replicas on it, as the cluster knows it now
    private void replicaBackend(long id, boolean alive, int capability) {
        Backend be = new Backend(id, "be" + id, 9050);
        be.setRestoreReuseCapability(capability);
        be.setAlive(alive);
        Mockito.when(systemInfo.getBackend(id)).thenReturn(be);
    }

    // no partition keeps its data or appends the increment: the usual snapshots are made, for the download
    private void assertAtomicDownloadsAll(RestoreJob job) {
        Assertions.assertEquals(0, job.getReuseResult().getKeptPartitions());
        Assertions.assertEquals(0, job.getReuseResult().getIncrementalPartitions());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(snapshotTasks(submitted).isEmpty());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreIncremental());
            Assertions.assertFalse(task.toThrift().isSetVersion());
        }
    }

    @Test
    public void testReplicaBackendsAreAConditionOfTheChains() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.replicaBackendReject = RestoreJob.REPLICA_BACKEND_DOWN;
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreReuseJudge.firstReject(in));
        // the conditions before it give the reason of a partition that fails more than one
        in.minPartitionBytes = 1000000;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstReject(in));

        in = incrementalInput(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
        in.replicaBackendReject = RestoreJob.MIXED_VERSIONS;
        Assertions.assertEquals(RestoreJob.MIXED_VERSIONS, RestoreReuseJudge.firstRejectIncremental(in));
        in.minPartitionBytes = 1000000;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstRejectIncremental(in));
    }

    @Test
    public void testAtomicPartitionsWithAReplicaOnABackendThatIsNotAliveAreDownloaded() {
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2L, (long) result.getRejected().get(RestoreJob.REPLICA_BACKEND_DOWN));
        Assertions.assertTrue(result.getDecisions().isEmpty());
        // no digest is asked for: the usual snapshots, as when the partitions are not candidates
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        assertAtomicDownloadsAll(job);
    }

    @Test
    public void testAtomicPartitionsWithAReplicaOnABackendWithoutTheCapabilityAreDownloaded() {
        // alive, and started again as a version that does not know the task: the check of the nodes at the start of
        // the job could not see it
        replicaBackend(CatalogMocker.BACKEND2_ID, true, 0);
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get(RestoreJob.MIXED_VERSIONS));
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(digestTasks(submitted).isEmpty());
        assertAtomicDownloadsAll(job);
    }

    // what the local source needs is the capability 1, the digest needs more: that is checked for all the nodes
    @Test
    public void testAtomicCandidatesNeedTheCapabilityOfTheLocalSourceOfTheBackends() {
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
        toVerifying(job);
        Assertions.assertFalse(newDigestTasks().isEmpty());
    }

    @Test
    public void testAtomicCapabilityOfTheBackendsIsNotCheckedIfNotRequired() {
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, true, 0);
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
    }

    // a backend that is not alive can not make the snapshot, the capability is not what it is about
    @Test
    public void testAtomicBackendThatIsNotAliveIsNotAskedEvenIfTheCapabilityIsNotRequired() {
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get(RestoreJob.REPLICA_BACKEND_DOWN));
    }

    // the non-atomic keep sends no task to the backends of the replicas: they are not looked at
    @Test
    public void testNonAtomicReuseDoesNotLookAtTheBackendsOfTheReplicas() {
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        RestoreJob job = prepareJob("full");
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
    }

    @Test
    public void testFindReplicaBackendReject() {
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p2()));
        // not alive: both partitions have a replica on the backend
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p2()));
        // gone from the cluster
        Mockito.when(systemInfo.getBackend(CatalogMocker.BACKEND1_ID)).thenReturn(null);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
        // the capability: the first of the local source is enough
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED - 1);
        Assertions.assertEquals(RestoreJob.MIXED_VERSIONS, RestoreJob.findReplicaBackendReject(p1()));
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        // appending the increment needs the capability of the digest
        Assertions.assertEquals(RestoreJob.MIXED_VERSIONS,
                RestoreJob.findReplicaBackendReject(p1(), RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST));
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1(), RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST));
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        // not required: the backend must be alive still
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, true, 0);
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
    }

    @Test
    public void testAtomicKeepIsDownloadedWhenABackendIsNotAliveAnyMoreWhenTheDecisionsAreFixed() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // the digests are those of the backup, then a backend goes down before the snapshots are asked for
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDecisions().size());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        Assertions.assertEquals(2, result.getDownloadedPartitions());
        assertAtomicDownloadsAll(job);
        // shown with the other reasons of a partition that is downloaded after it was judged
        String estimate = job.getReuseShadowStats().toJson(result);
        Assertions.assertTrue(estimate.contains("\"download_other\":2"), estimate);
    }

    @Test
    public void testAtomicKeepIsDownloadedWhenABackendIsOfAnOldVersionWhenTheDecisionsAreFixed() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // started again as an old version
        replicaBackend(CatalogMocker.BACKEND3_ID, true, 0);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        assertAtomicDownloadsAll(job);
    }

    @Test
    public void testAtomicIncrementalIsDownloadedWhenABackendIsNotAliveAnyMoreWhenTheDecisionsAreFixed() {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = prepareAtomicJob(incrementalJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        replicaBackend(CatalogMocker.BACKEND2_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDownloadedPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertFalse(decision.incremental);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        assertAtomicDownloadsAll(job);
    }

    // The increment is appended by what only the capability of the digest (3) understands, while the snapshot of the
    // local source of a partition that is kept needs the capability 1: a backend that reports 1 when the decisions are
    // fixed, as it was started again as the version that only keeps by the state token after it was asked for the
    // digest (the digests are in), downgrades the partition that appends the increment, not the one that is kept.
    @Test
    public void testAtomicIncrementalIsDownloadedWhenABackendLostTheCapabilityOfTheDigestWhenTheDecisionsAreFixed() {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = prepareAtomicJob(incrementalJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // the capability of the backend goes from 3 to 1 after the digests of the increment were asked for
        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDecisions().size());
        Assertions.assertEquals(2, result.getDownloadedPartitions());
        Assertions.assertEquals(0, result.getIncrementalPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertFalse(decision.incremental);
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        assertAtomicDownloadsAll(job);
    }

    @Test
    public void testNonAtomicIncrementalIsDownloadedWhenABackendLostTheCapabilityOfTheDigestWhenTheDecisionsAreFixed() {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = newJob(incrementalJobInfo(), "full");
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // BE2 downgrades from capability 3 to 1 while digest tasks are in flight.
        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDecisions().size());
        Assertions.assertEquals(2, result.getDownloadedPartitions());
        Assertions.assertEquals(0, result.getIncrementalPartitions());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertFalse(decision.incremental);
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), snapshotTasks(submitted).size());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof SnapshotTask
                && ((SnapshotTask) t).isRestoreIncremental()));
    }

    // the same backend, the capability of the digest not lost: the increment is appended, as the digests said
    @Test
    public void testAtomicIncrementalStandsWhenTheBackendsKeepTheCapabilityOfTheDigestWhenTheDecisionsAreFixed() {
        Config.enable_restore_incremental_append = true;
        RestoreJob job = prepareAtomicJob(incrementalJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getIncrementalPartitions());
        Assertions.assertEquals(0, result.getDownloadedPartitions());
    }

    // the partition that is kept needs the capability of the local source only, the one of the digest is not asked
    @Test
    public void testAtomicKeepStandsWhenABackendHasTheCapabilityOfTheLocalSourceOnlyWhenTheDecisionsAreFixed() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertEquals(0, job.getReuseResult().getDownloadedPartitions());
    }

    // a partition whose backends are fine is not touched by the one of another
    @Test
    public void testAtomicKeepStandsWhenTheBackendsAreFineWhenTheDecisionsAreFixed() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertEquals(0, job.getReuseResult().getDownloadedPartitions());
    }

    // ---------------------------------------------------------------------------------------------
    // the kept partitions loaded by the snapshot task (restore_reuse_kept_load_at_snapshot)
    // ---------------------------------------------------------------------------------------------

    // An atomic restore of the backup of the table itself, up to SNAPSHOTING: every partition is kept.
    private RestoreJob atomicKeptJob() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        return job;
    }

    @Test
    public void testKeptSnapshotTasksCarryTheKeptLoadFlag() {
        newHandler();
        boolean orig = Config.restore_reuse_kept_load_at_snapshot;
        boolean origAtomic = Config.enable_restore_atomic_reuse;
        try {
            Config.restore_reuse_kept_load_at_snapshot = true;
            RestoreJob job = atomicKeptJob();
            List<SnapshotTask> snapshots = snapshotTasks(submitted);
            Assertions.assertFalse(snapshots.isEmpty());
            for (SnapshotTask task : snapshots) {
                Assertions.assertTrue(task.isRestoreLocalSource());
                Assertions.assertTrue(task.isRestoreKeptLoad());
                Assertions.assertFalse(task.isRestoreIncremental());
                Assertions.assertTrue(task.toThrift().isRestoreKeptLoad());
                Assertions.assertTrue(task.toThrift().isSetJobId());
            }
            // one job of the tables at a time
            Assertions.assertTrue(job.cancel().ok());
            // the local base of an incremental partition is loaded by restore_incremental, not by the kept flag
            submitted.clear();
            job = atomicIncrementalJob(Maps.newHashMap());
            for (SnapshotTask task : snapshotTasks(submitted)) {
                Assertions.assertTrue(task.isRestoreLocalSource());
                Assertions.assertTrue(task.isRestoreIncremental());
                Assertions.assertFalse(task.isRestoreKeptLoad());
                Assertions.assertFalse(task.toThrift().isSetRestoreKeptLoad());
            }
            Assertions.assertTrue(job.cancel().ok());
            // the switch off: the plain local snapshot, the move loads it
            Config.restore_reuse_kept_load_at_snapshot = false;
            submitted.clear();
            job = atomicKeptJob();
            for (SnapshotTask task : snapshotTasks(submitted)) {
                Assertions.assertTrue(task.isRestoreLocalSource());
                Assertions.assertFalse(task.isRestoreKeptLoad());
                Assertions.assertFalse(task.toThrift().isSetRestoreKeptLoad());
            }
            Assertions.assertTrue(job.cancel().ok());
            // a snapshot of the usual restore has none of it
            Config.enable_restore_atomic_reuse = false;
            submitted.clear();
            RestoreJob plain = newAtomicJob(selfBackupJobInfo(), "full");
            Deencapsulation.invoke(plain, "checkAndPrepareMeta");
            Deencapsulation.invoke(plain, "allReplicasCreated");
            for (SnapshotTask task : snapshotTasks(submitted)) {
                Assertions.assertFalse(task.isRestoreLocalSource());
                Assertions.assertFalse(task.isRestoreKeptLoad());
            }
        } finally {
            Config.restore_reuse_kept_load_at_snapshot = orig;
            Config.enable_restore_atomic_reuse = origAtomic;
        }
    }

    @Test
    public void testKeptMoveTasksAreUnchangedOnTheWireButMarked() {
        newHandler();
        boolean orig = Config.restore_reuse_kept_load_at_snapshot;
        try {
            for (boolean loadAtSnapshot : new boolean[] {true, false}) {
                Config.restore_reuse_kept_load_at_snapshot = loadAtSnapshot;
                RestoreJob job = atomicKeptJob();
                List<DirMoveTask> moves = toCommitting(job);
                Assertions.assertFalse(moves.isEmpty());
                for (DirMoveTask move : moves) {
                    // the backend tells the case by the snapshot dir, the request is the plain move
                    Assertions.assertTrue(move.isLocalSourceKept());
                    Assertions.assertTrue(move.isLocalSourceLoaded());
                    Assertions.assertNull(move.getIncrementalRange());
                    org.apache.doris.thrift.TMoveDirReq req = move.toThrift();
                    Assertions.assertFalse(req.isSetIncremental());
                    Assertions.assertFalse(req.isSetLocalSourceLoaded());
                    Assertions.assertFalse(req.isSetBackupLogicalDigest());
                    Assertions.assertEquals(job.getJobId(), req.getJobId());
                }
                Assertions.assertTrue(job.cancel().ok());
            }
        } finally {
            Config.restore_reuse_kept_load_at_snapshot = orig;
        }
    }

    @Test
    public void testNotRetryableKeptMoveCancelsAtOnce() {
        newHandler();
        RestoreJob job = atomicKeptJob();
        DirMoveTask move = toCommitting(job).get(0);
        failed(move, 1);
        Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR,
                "(127.0.0.1)[INTERNAL_ERROR]" + RestoreJob.RESTORE_NOT_RETRYABLE + " no evidence of the load")));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue(job.getStatus().getErrMsg().contains(RestoreJob.RESTORE_NOT_RETRYABLE),
                job.getStatus().getErrMsg());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        // the table being replaced is not touched
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
    }

    @Test
    public void testOtherKeptMoveErrorsCancelAfterTheMaxRetry() {
        newHandler();
        int origMax = Config.restore_local_source_task_max_retry;
        Config.restore_local_source_task_max_retry = 2;
        try {
            RestoreJob job = atomicKeptJob();
            DirMoveTask move = toCommitting(job).get(0);
            for (int i = 1; i <= 2; i++) {
                failed(move, 1);
                Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR, "boom")));
                Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState(), "failure " + i);
            }
            failed(move, 1);
            Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR, "boom")));
            Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        } finally {
            Config.restore_local_source_task_max_retry = origMax;
        }
    }

    @Test
    public void testKeptLoadedTabletsAreSummedIntoTheDownloadStats() throws Exception {
        newHandler();
        RestoreJob job = atomicKeptJob();
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        for (SnapshotTask task : snapshots) {
            TFinishTaskRequest report = new TFinishTaskRequest();
            report.setTaskStatus(new TStatus(TStatusCode.OK));
            report.setSnapshotPath("/path/snapshot/" + task.getTabletId());
            TDownloadStats stats = new TDownloadStats();
            stats.setLocalSourceTablets(1);
            stats.setLocalSourceLoadedTablets(1);
            stats.setLocalSourceLinkedFiles(2);
            stats.setLocalSourceLinkedBytes(1000);
            report.setDownloadStats(stats);
            Assertions.assertTrue(job.finishTabletSnapshotTask(task, report));
        }
        Assertions.assertEquals(snapshots.size(), job.getDownloadStats().getLocalSourceLoadedTablets());
        String download = job.getFullInfo().stream().filter(x -> x.contains("atomic_local")).findFirst().orElse("");
        Assertions.assertTrue(download.contains("\"loaded_tablets\":" + snapshots.size()), download);
        // persisted with the job
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        RestoreJob replayed = writeAndRead(job);
        Assertions.assertEquals(snapshots.size(), replayed.getDownloadStats().getLocalSourceLoadedTablets());
    }

    @Test
    public void testRunAfterCatalogReadyIsolatesAFailingJob() {
        BackupHandler handler = newHandler();
        Deencapsulation.setField(handler, "isInit", true);
        AbstractJob bad = Mockito.mock(AbstractJob.class);
        Mockito.when(bad.getJobId()).thenReturn(1L);
        Mockito.doThrow(new IllegalStateException("boom")).when(bad).run();
        AbstractJob good = Mockito.mock(AbstractJob.class);
        Mockito.when(good.getJobId()).thenReturn(2L);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 1L, bad);
        Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 2L, good);
        handler.runAfterCatalogReady();
        // the failing job does not stop the round
        Mockito.verify(bad).run();
        Mockito.verify(good).run();
    }

    // ---------------------------------------------------------------------------------------------
    // backup_restore_merge_idle_ticks and backup_restore_run_on_task_finish
    // ---------------------------------------------------------------------------------------------

    // the state of the job at every edit log written from now on. The DOWNLOAD journal is logged by
    // logRestoreJob(Writable, Runnable), as the job itself or serialized by the job (SerializedJournalEntity): its
    // state is read from what a follower reads.
    private List<RestoreJobState> loggedStates() {
        List<RestoreJobState> states = Lists.newArrayList();
        Mockito.doAnswer(inv -> {
            states.add(((RestoreJob) inv.getArgument(0)).getState());
            return null;
        }).when(editLog).logRestoreJob(Mockito.any(RestoreJob.class));
        Mockito.doAnswer(inv -> {
            states.add(readJournal(inv.getArgument(0)).getState());
            // like the EditLog: the journal has its place in the log
            ((Runnable) inv.getArgument(1)).run();
            return null;
        }).when(editLog).logRestoreJob(Mockito.any(Writable.class), Mockito.any(Runnable.class));
        return states;
    }

    // the job a follower reads from a restore journal: the job itself, or the job serialized by itself
    private static RestoreJob readJournal(Writable journal) throws Exception {
        if (journal instanceof RestoreJob) {
            return (RestoreJob) journal;
        }
        DataOutputBuffer buffer = new DataOutputBuffer();
        journal.write(buffer);
        return RestoreJob.read(new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength())));
    }

    @Test
    public void testMergedTicksRestoreSendsDownloadAndCommitInTheSameRun() {
        newHandler();
        boolean orig = Config.backup_restore_merge_idle_ticks;
        try {
            // the switch off: one state per run
            Config.backup_restore_merge_idle_ticks = false;
            RestoreJob job = atomicKeptJob();
            finishSnapshots(job, snapshotTasks(submitted), 700, 0);
            List<RestoreJobState> states = loggedStates();
            job.run();
            Assertions.assertEquals(RestoreJobState.DOWNLOAD, job.getState());
            Assertions.assertEquals(Lists.newArrayList(RestoreJobState.DOWNLOAD), states);
            job.run();
            Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            Assertions.assertEquals(Lists.newArrayList(RestoreJobState.DOWNLOAD, RestoreJobState.COMMIT), states);
            Assertions.assertTrue(job.cancel().ok());

            // the switch on, nothing to download: from the snapshots to the moves in one run, the same logs
            Config.backup_restore_merge_idle_ticks = true;
            job = atomicKeptJob();
            finishSnapshots(job, snapshotTasks(submitted), 700, 0);
            submitted.clear();
            states = loggedStates();
            job.run();
            Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            Assertions.assertEquals(Lists.newArrayList(RestoreJobState.DOWNLOAD, RestoreJobState.COMMIT), states);
            Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DownloadTask));
            Assertions.assertTrue(submitted.stream().anyMatch(t -> t instanceof DirMoveTask));
            // waits for the moves
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
            Assertions.assertEquals(2, states.size());
            Assertions.assertTrue(job.cancel().ok());

            // something to download: the download tasks are sent in the round of the snapshots, then it waits
            job = atomicIncrementalJob(Maps.newHashMap());
            finishSnapshots(job, snapshotTasks(submitted), 700, 0);
            submitted.clear();
            states = loggedStates();
            job.run();
            Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
            Assertions.assertEquals(Lists.newArrayList(RestoreJobState.DOWNLOAD), states);
            Assertions.assertTrue(submitted.stream().anyMatch(t -> t instanceof DownloadTask));
            job.run();
            Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        } finally {
            Config.backup_restore_merge_idle_ticks = orig;
        }
    }

    @Test
    public void testPauseDebugPointStopsTheMergedRun() {
        newHandler();
        boolean orig = Config.backup_restore_merge_idle_ticks;
        boolean origDebug = Config.enable_debug_points;
        try {
            Config.backup_restore_merge_idle_ticks = true;
            Config.enable_debug_points = true;
            RestoreJob job = atomicKeptJob();
            finishSnapshots(job, snapshotTasks(submitted), 700, 0);
            DebugPointUtil.addDebugPointWithValue("FE.PAUSE_NON_PENDING_RESTORE_JOB", job.getLabel());
            job.run();
            Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
            DebugPointUtil.removeDebugPoint("FE.PAUSE_NON_PENDING_RESTORE_JOB");
            job.run();
            Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        } finally {
            DebugPointUtil.removeDebugPoint("FE.PAUSE_NON_PENDING_RESTORE_JOB");
            Config.enable_debug_points = origDebug;
            Config.backup_restore_merge_idle_ticks = orig;
        }
    }

    // runs everything the nudge thread of the handler has been given so far
    private static void drainNudges(BackupHandler handler) throws Exception {
        ExecutorService executor = Deencapsulation.getField(handler, "nudgeExecutor");
        executor.submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

    private AbstractJob mockJob(long jobId) {
        AbstractJob job = Mockito.mock(AbstractJob.class);
        Mockito.when(job.getJobId()).thenReturn(jobId);
        return job;
    }

    @Test
    public void testNudgeRunsTheCurrentJobOnceAndDedupes() throws Exception {
        BackupHandler handler = newHandler();
        boolean orig = Config.backup_restore_run_on_task_finish;
        try {
            Deencapsulation.setField(handler, "isInit", true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            AbstractJob job = mockJob(7);
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, job);
            // the switch off: nothing
            Config.backup_restore_run_on_task_finish = false;
            handler.nudge(5, 7);
            drainNudges(handler);
            Mockito.verify(job, Mockito.never()).run();
            // on: run once, and once for several nudges before it runs
            Config.backup_restore_run_on_task_finish = true;
            ExecutorService executor = Deencapsulation.getField(handler, "nudgeExecutor");
            CountDownLatch gate = new CountDownLatch(1);
            executor.execute(() -> {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            handler.nudge(5, 7);
            handler.nudge(5, 7);
            gate.countDown();
            drainNudges(handler);
            Mockito.verify(job, Mockito.times(1)).run();
            // a nudge after it ran: once more
            handler.nudge(5, 7);
            drainNudges(handler);
            Mockito.verify(job, Mockito.times(2)).run();
            // a job which is done, or of another database: not run
            Mockito.when(job.isDone()).thenReturn(true);
            handler.nudge(5, 7);
            handler.nudge(6, 7);
            drainNudges(handler);
            Mockito.verify(job, Mockito.times(2)).run();
        } finally {
            Config.backup_restore_run_on_task_finish = orig;
        }
    }

    @Test
    public void testNudgeIsIgnoredWhenNotMaster() throws Exception {
        BackupHandler handler = newHandler();
        boolean orig = Config.backup_restore_run_on_task_finish;
        try {
            Config.backup_restore_run_on_task_finish = true;
            Deencapsulation.setField(handler, "isInit", true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(false);
            AbstractJob job = mockJob(7);
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, job);
            handler.nudge(5, 7);
            drainNudges(handler);
            Mockito.verify(job, Mockito.never()).run();
            // the master, but the handler not initialized yet
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            Deencapsulation.setField(handler, "isInit", false);
            handler.nudge(5, 7);
            drainNudges(handler);
            Mockito.verify(job, Mockito.never()).run();
        } finally {
            Config.backup_restore_run_on_task_finish = orig;
        }
    }

    @Test
    public void testNudgeIsIgnoredWhenTheJobObjectWasReplaced() throws Exception {
        BackupHandler handler = newHandler();
        boolean orig = Config.backup_restore_run_on_task_finish;
        try {
            Config.backup_restore_run_on_task_finish = true;
            Deencapsulation.setField(handler, "isInit", true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            AbstractJob old = mockJob(7);
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, old);
            ExecutorService executor = Deencapsulation.getField(handler, "nudgeExecutor");
            CountDownLatch gate = new CountDownLatch(1);
            executor.execute(() -> {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            handler.nudge(5, 7);
            // replaced by the replay of the same job: the new object is the one run, the old one never
            AbstractJob replayed = mockJob(7);
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, replayed);
            gate.countDown();
            drainNudges(handler);
            Mockito.verify(old, Mockito.never()).run();
            Mockito.verify(replayed, Mockito.times(1)).run();
            // another job is the current one of the database now: the nudge of the old id does nothing
            AbstractJob next = mockJob(8);
            Mockito.when(replayed.isDone()).thenReturn(true);
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, next);
            handler.nudge(5, 7);
            drainNudges(handler);
            Mockito.verify(replayed, Mockito.times(1)).run();
            Mockito.verify(next, Mockito.never()).run();
        } finally {
            Config.backup_restore_run_on_task_finish = orig;
        }
    }

    // A nudged job is not run beside the job the daemon is running (the jobs are still run one at a time), and
    // a nudge waiting for the daemon does not run again a job the daemon has run to its end meanwhile.
    @Test
    public void testNudgedRunDoesNotOverlapTheDaemonRun() throws Exception {
        BackupHandler handler = newHandler();
        boolean orig = Config.backup_restore_run_on_task_finish;
        try {
            Config.backup_restore_run_on_task_finish = true;
            Deencapsulation.setField(handler, "isInit", true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            CountDownLatch aStarted = new CountDownLatch(1);
            CountDownLatch releaseA = new CountDownLatch(1);
            AtomicBoolean aRunning = new AtomicBoolean(false);
            AtomicBoolean aDone = new AtomicBoolean(false);
            AtomicBoolean overlap = new AtomicBoolean(false);
            AbstractJob a = mockJob(7);
            Mockito.when(a.isDone()).thenAnswer(inv -> aDone.get());
            Mockito.doAnswer(inv -> {
                aRunning.set(true);
                aStarted.countDown();
                releaseA.await(10, TimeUnit.SECONDS);
                aDone.set(true);
                aRunning.set(false);
                return null;
            }).when(a).run();
            AbstractJob b = mockJob(8);
            Mockito.doAnswer(inv -> {
                overlap.compareAndSet(false, aRunning.get());
                return null;
            }).when(b).run();
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 5L, a);

            // the daemon round runs A, which is held
            Thread daemon = new Thread(handler::runAfterCatalogReady);
            daemon.start();
            Assertions.assertTrue(aStarted.await(10, TimeUnit.SECONDS));
            // B of another database is nudged, and A too
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", 6L, b);
            handler.nudge(6, 8);
            handler.nudge(5, 7);
            Thread.sleep(300);
            Mockito.verify(b, Mockito.never()).run();
            releaseA.countDown();
            daemon.join(10000);
            drainNudges(handler);
            Mockito.verify(b, Mockito.times(1)).run();
            Assertions.assertFalse(overlap.get(), "B was run beside A");
            // A was run to its end by the daemon: its nudge did not run it again
            Mockito.verify(a, Mockito.times(1)).run();
        } finally {
            Config.backup_restore_run_on_task_finish = orig;
        }
    }

    // a rolling upgrade from a version which keeps partitions by their state token only (1): be2 is not upgraded yet
    private void mockMixedCluster() {
        mockCluster();
        // the master itself has not been heard from (0), it is this build
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 3);
        backend(1, 3);
        backend(2, 1);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        Assertions.assertTrue(RestoreJob.findNodeWithoutDigestCapability().contains("be2"));
    }

    private void makeTableMow() {
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        digestAlgo = 2;
    }

    @Test
    public void testBackendOfCapability1GetsNoDigestTask() {
        mockMixedCluster();
        assertNotReused(prepareJob("full"));
    }

    @Test
    public void testBackendOfCapability1GetsNoIncrement() {
        mockMixedCluster();
        RestoreJob job = prepareIncrementalJob("full");
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
        Assertions.assertFalse(versionInfo(job).isEmpty());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        // not VERIFYING: no digest task is sent, and no partition is appended to
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(newDigestTasks().isEmpty());
        Assertions.assertEquals(0, job.getReuseResult().getIncrementalPartitions());
    }

    @Test
    public void testBackendOfCapability1DownloadsMowTables() {
        mockMixedCluster();
        makeTableMow();
        assertNotReused(prepareJob("full"));
        // the table level capability is not a case of the unsupported ones
        Assertions.assertEquals(RestoreReuseShadowStats.Unsupported.NONE,
                RestoreReuseShadowStats.checkUnsupported(false, tbl2, p1()));
    }

    @Test
    public void testFollowerOfCapability1SendsNoDigestTask() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 1);
        backend(1, 3);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        Assertions.assertTrue(RestoreJob.findNodeWithoutDigestCapability().contains("fe2"));
        assertNotReused(prepareJob("full"));
    }

    @Test
    public void testAllNodesOfCapability3ReuseMowTables() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 3);
        // an observer does not take part
        frontend(FrontendNodeType.OBSERVER, "fe3", 0);
        backend(1, 3);
        backend(2, 3);
        Assertions.assertNull(RestoreJob.findNodeWithoutDigestCapability());
        makeTableMow();
        assertReused(prepareJob("full"));
    }

    @Test
    public void testDeadBackendDoesNotTakePart() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 1);
        backend(1, 1);
        // a dead backend that cannot do it is in the list of the backends, and is skipped
        Backend be2 = new Backend(2, "be2", 9050);
        be2.setRestoreReuseCapability(0);
        be2.setAlive(false);
        aliveBackends.add(be2);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        // once it is alive again, it is the node without the capability
        be2.setAlive(true);
        Assertions.assertNotNull(RestoreJob.findNodeWithoutReuseCapability());
    }

    @Test
    public void testCapabilityIsNotCheckedIfNotRequired() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 1);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 0);
        backend(1, 0);
        boolean orig = Config.restore_reuse_require_capability;
        Config.restore_reuse_require_capability = false;
        try {
            Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
            assertReused(prepareJob("full"));
        } finally {
            Config.restore_reuse_require_capability = orig;
        }
    }

    // The unknown state of the nodes is taken as not capable.
    @Test
    public void testFailureToReadTheNodesIsNotCapable() {
        Mockito.when(env.getSelfNode()).thenThrow(new IllegalStateException("boom"));
        Assertions.assertNotNull(RestoreJob.findNodeWithoutReuseCapability());
    }

    // The backend says the downloaded snapshot does not match the manifest as an internal error with the prefix. The
    // report of a digest task is a degrade (the partition is downloaded), the job is not cancelled by it.
    @Test
    public void testManifestMismatchReportOfADigestTask() {
        TFinishTaskRequest report = new TFinishTaskRequest();
        TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
        status.setErrorMsgs(Lists.newArrayList("(127.0.0.1)" + RestoreJob.RESTORE_MANIFEST_MISMATCH
                + "decomposed digest of tablet 1 does not match the root"));
        report.setTaskStatus(status);
        // recognized by the prefix, not by the status code
        Assertions.assertTrue(RestoreJob.isManifestMismatch(report.getTaskStatus()));
        Assertions.assertFalse(RestoreJob.isManifestMismatch(new TStatus(TStatusCode.INTERNAL_ERROR)));
        TStatus plain = new TStatus(TStatusCode.INTERNAL_ERROR);
        plain.setErrorMsgs(Lists.newArrayList("(127.0.0.1)[INTERNAL_ERROR]boom"));
        Assertions.assertFalse(RestoreJob.isManifestMismatch(plain));

        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Map<Long, TFinishTaskRequest> faulty = Maps.newHashMap();
        for (RestoreDigestTask task : tasks) {
            if (task.getPartitionId() == p1().getId()) {
                faulty.put(task.getSignature(), report);
            }
        }
        reportAll(job, tasks, faulty);
        waitDigests(job);
        Assertions.assertNotEquals(RestoreJobState.CANCELLED, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
    }

    // ---------------------------------------------------------------------------------------------
    // capacity: results held, release of the digests, limits
    // ---------------------------------------------------------------------------------------------

    private static Map<Long, LogicalDigestInfo> digestResultsOf(RestoreJob job) {
        return Deencapsulation.getField(job, "digestResults");
    }

    private static List<RestoreJob.ReuseCandidate> candidatesOf(RestoreJob job) {
        return Deencapsulation.getField(job, "reuseCandidates");
    }

    private RestoreJob.ReuseCandidate candidateOf(RestoreJob job, Partition part) {
        return candidatesOf(job).stream().filter(c -> c.partitionId == part.getId()).findFirst().get();
    }

    @Test
    public void testPartitionIsDecidedWhenItsReplicasAreAllIn() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        List<RestoreDigestTask> p1Tasks = tasks.stream().filter(t -> t.getPartitionId() == p1().getId())
                .collect(Collectors.toList());
        List<RestoreDigestTask> p2Tasks = tasks.stream().filter(t -> t.getPartitionId() == p2().getId())
                .collect(Collectors.toList());
        Assertions.assertTrue(p1Tasks.size() > 1);
        Assertions.assertEquals(tasks.size(), p1Tasks.size() + p2Tasks.size());

        // all but the last replica of p1, and the first of p2: held, nothing is decided
        for (int i = 0; i < p1Tasks.size() - 1; i++) {
            Assertions.assertTrue(job.finishRestoreDigestTask(p1Tasks.get(i), okReport(ROOT_P1, SIG, 1)));
        }
        Assertions.assertTrue(job.finishRestoreDigestTask(p2Tasks.get(0), okReport(ROOT_P2, SIG, 1)));
        Assertions.assertEquals(p1Tasks.size(), digestResultsOf(job).size());
        Assertions.assertFalse(candidateOf(job, p1()).decided);
        Assertions.assertFalse(candidateOf(job, p2()).decided);

        // the last replica of p1: p1 is decided at once and its results are dropped
        Assertions.assertTrue(job.finishRestoreDigestTask(p1Tasks.get(p1Tasks.size() - 1),
                okReport(ROOT_P1, SIG, 1)));
        Assertions.assertTrue(candidateOf(job, p1()).decided);
        Assertions.assertTrue(candidateOf(job, p1()).kept);
        Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, candidateOf(job, p1()).reason);
        Assertions.assertEquals(1, digestResultsOf(job).size());
        Assertions.assertFalse(candidateOf(job, p2()).decided);

        // p2 is a mismatch, decided as soon as its replicas are in
        for (int i = 1; i < p2Tasks.size(); i++) {
            Assertions.assertTrue(job.finishRestoreDigestTask(p2Tasks.get(i), okReport("dead", SIG, 1)));
        }
        Assertions.assertTrue(candidateOf(job, p2()).decided);
        Assertions.assertFalse(candidateOf(job, p2()).kept);
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_ROOT_MISMATCH, candidateOf(job, p2()).reason);
        Assertions.assertTrue(digestResultsOf(job).isEmpty());

        // a late report of a decided partition is not kept
        Assertions.assertTrue(job.finishRestoreDigestTask(p1Tasks.get(0), okReport(ROOT_P1, SIG, 1)));
        Assertions.assertTrue(digestResultsOf(job).isEmpty());

        // the end of the round decides nothing more, the result is the one of the decisions
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertTrue(result.isKept(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(digestResultsOf(job).isEmpty());
    }

    @Test
    public void testResultsHeldAreBoundedByTheUndecidedPartitions() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        int maxHeld = 0;
        // the replicas of the partitions come in an interleaved order
        List<RestoreDigestTask> p1Tasks = tasks.stream().filter(t -> t.getPartitionId() == p1().getId())
                .collect(Collectors.toList());
        List<RestoreDigestTask> p2Tasks = tasks.stream().filter(t -> t.getPartitionId() == p2().getId())
                .collect(Collectors.toList());
        for (int i = 0; i < Math.max(p1Tasks.size(), p2Tasks.size()); i++) {
            if (i < p1Tasks.size()) {
                job.finishRestoreDigestTask(p1Tasks.get(i), okReport(ROOT_P1, SIG, 1));
                maxHeld = Math.max(maxHeld, digestResultsOf(job).size());
            }
            if (i < p2Tasks.size()) {
                job.finishRestoreDigestTask(p2Tasks.get(i), okReport(ROOT_P2, SIG, 1));
                maxHeld = Math.max(maxHeld, digestResultsOf(job).size());
            }
        }
        // never all the replicas of the job at once
        Assertions.assertTrue(maxHeld < tasks.size(), maxHeld + " of " + tasks.size());
        Assertions.assertTrue(digestResultsOf(job).isEmpty());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
    }

    @Test
    public void testTimedOutPartitionIsDownloadedAndHoldsNothing() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // p1 is complete, p2 lacks one replica
        List<RestoreDigestTask> p2Tasks = Lists.newArrayList();
        for (RestoreDigestTask task : tasks) {
            if (task.getPartitionId() == p1().getId()) {
                job.finishRestoreDigestTask(task, okReport(ROOT_P1, SIG, 1));
            } else {
                p2Tasks.add(task);
            }
        }
        for (int i = 0; i < p2Tasks.size() - 1; i++) {
            job.finishRestoreDigestTask(p2Tasks.get(i), okReport(ROOT_P2, SIG, 1));
        }
        Assertions.assertEquals(p2Tasks.size() - 1, digestResultsOf(job).size());
        Config.restore_digest_timeout_s = 0;
        Deencapsulation.setField(job, "verifyRoundStartMs", System.currentTimeMillis() - 10000);
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertTrue(result.isKept(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_TIMEOUT,
                result.getDecisions().stream().filter(d -> d.partitionId == p2().getId()).findFirst().get().reason);
        Assertions.assertTrue(digestResultsOf(job).isEmpty());
    }

    // the index of the backup of the partition (the self backup has the ids of the local partition)
    private BackupJobInfo.BackupIndexInfo backupIndex(RestoreJob job, Partition part) {
        return job.jobInfo.getIndexInfo(part.getId(), part.getBaseIndex().getId());
    }

    private LogicalDigestInfo backupDigest(RestoreJob job, long tablet) {
        Partition part = tablet == tabletOf(p1()) ? p1() : p2();
        return job.jobInfo.getLogicalDigest(part.getId(), part.getBaseIndex().getId(), tablet);
    }

    @Test
    public void testDigestsOfTheJobInfoAreReleasedAfterVerifying() {
        RestoreJob job = prepareJob("full");
        long tablet = tabletOf(p1());
        Assertions.assertNotNull(backupDigest(job, tablet));
        toVerifying(job);
        // still needed while verifying
        Assertions.assertNotNull(backupDigest(job, tablet));
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertNull(backupDigest(job, tablet));
        BackupJobInfo.BackupIndexInfo idxInfo = job.jobInfo.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME)
                .getPartInfo(p1().getName()).getIdx(tbl2.getIndexNameById(p1().getBaseIndex().getId()));
        Assertions.assertFalse(idxInfo.hasPrefixDigest(tablet));
        Assertions.assertNull(idxInfo.getLogicalDigestAt(0));
        Assertions.assertNull(idxInfo.logicalDigests);
        Assertions.assertNull(idxInfo.logicalDigestRootArray);
        Assertions.assertNull(idxInfo.logicalDigestNoneArray);
        // the decisions are what the job keeps
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
    }

    @Test
    public void testDigestsAreReleasedWhenNothingIsVerified() {
        Config.enable_restore_partition_reuse = false;
        RestoreJob job = prepareJob("full");
        // no candidates: straight to SNAPSHOTING, the digests are of no use
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertNull(backupDigest(job, tabletOf(p1())));
    }

    @Test
    public void testIncrementalAppendKeepsTheDigestOfItsTablets() {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        reportPrefix(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getIncrementalPartitions());
        // the digest sent with the move task survives, and so do the manifest roots to download
        Assertions.assertNotNull(backupDigest(job, tabletOf(p1())));
        Assertions.assertEquals(SIG, backupDigest(job, tabletOf(p1())).schemaSig);
        Assertions.assertFalse(backupIndex(job, p1()).hasPrefixDigest(tabletOf(p1())));
        Assertions.assertEquals("m" + tabletOf(p1()), job.jobInfo.getManifestRoot(p1().getId(),
                p1().getBaseIndex().getId(), tabletOf(p1())));
    }

    @Test
    public void testRestoreReuseMaxTabletsNotExceeded() {
        long orig = Config.restore_reuse_max_tablets;
        try {
            long tablets = selfBackupJobInfo().getTabletNum();
            Assertions.assertTrue(tablets >= 2, "tablets " + tablets);
            // the limit is reached, not exceeded
            Config.restore_reuse_max_tablets = tablets;
            RestoreJob job = prepareJob("full");
            Assertions.assertEquals(RestoreJobState.CREATING, job.getState());
            Assertions.assertFalse(candidatesOf(job).isEmpty());
            Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty());
            Assertions.assertEquals(0, job.getReuseShadowStats().getL0PassedButTooManyTablets());
            Assertions.assertEquals(2, job.getReuseShadowStats().getReusable());
        } finally {
            Config.restore_reuse_max_tablets = orig;
        }
    }

    @Test
    public void testRestoreReuseMaxTabletsExceeded() {
        long orig = Config.restore_reuse_max_tablets;
        try {
            long tablets = selfBackupJobInfo().getTabletNum();
            // exceeded: no candidate, no digest task, everything is downloaded
            Config.restore_reuse_max_tablets = tablets - 1;
            RestoreJob job = prepareJob("full");
            Assertions.assertTrue(candidatesOf(job).isEmpty());
            Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get(RestoreJob.TOO_MANY_TABLETS));
            Assertions.assertEquals(0, job.getReuseResult().getKeptPartitions());
            // counted in the estimate, not as reusable
            RestoreReuseShadowStats stats = job.getReuseShadowStats();
            Assertions.assertEquals(2, stats.getL0PassedButTooManyTablets());
            Assertions.assertEquals(0, stats.getReusable());
            Assertions.assertEquals(0, stats.getReusableForward());
            Assertions.assertEquals(0, stats.getReusableReverse());
            Assertions.assertEquals(0, stats.getReusableTable());
            Assertions.assertEquals(0, stats.getL0PassedButMixedVersions());
            List<String> info = job.getInfo(false);
            com.google.gson.JsonObject estimate = com.google.gson.JsonParser.parseString(
                    info.get(info.size() - 3)).getAsJsonObject();
            Assertions.assertEquals(2, estimate.get("too_many_tablets").getAsLong());
            Assertions.assertEquals(2, estimate.get("l0_passed_but_too_many_tablets").getAsLong());
            // the digests are released at once
            Assertions.assertNull(backupDigest(job, tabletOf(p1())));
            // and the job goes on to download
            Deencapsulation.invoke(job, "allReplicasCreated");
            Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
            Assertions.assertTrue(newDigestTasks().isEmpty());
            Assertions.assertEquals(2, versionInfo(job).size());
        } finally {
            Config.restore_reuse_max_tablets = orig;
        }
    }

    @Test
    public void testBackupWithoutDigestBecauseOfTooManyTablets() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.jobInfo.logicalDigestSkipReason = "TOO_MANY_TABLETS:3000000>500000";
        for (BackupOlapTableInfo tblInfo : in.jobInfo.backupOlapTableObjects.values()) {
            for (BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
                for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                    idxInfo.clearLogicalDigests();
                }
            }
        }
        Assertions.assertEquals("NO_DIGEST_TOO_MANY_TABLETS", RestoreReuseJudge.firstReject(in));
        in.jobInfo.logicalDigestSkipReason = null;
        Assertions.assertEquals("NO_DIGEST", RestoreReuseJudge.firstReject(in));
    }

    // ---------------------------------------------------------------------------------------------
    // backup_restore_run_on_task_finish: the call sites of nudgeIfIdle in the finish reports of a real RestoreJob
    // ---------------------------------------------------------------------------------------------

    private interface Report {
        void send(RestoreJob job);
    }

    // The reports of the tasks a job waits for, in the order they are sent, and a repeat of the last one.
    private static final class NudgeSite {
        private RestoreJob job;
        private final List<Report> reports = Lists.newArrayList();
        private Report duplicateOfLast;
    }

    // RestoreJob.finishTabletSnapshotTask: a kept restore in SNAPSHOTING
    private NudgeSite snapshotSite() {
        NudgeSite site = new NudgeSite();
        site.job = atomicKeptJob();
        List<SnapshotTask> tasks = snapshotTasks(submitted);
        for (SnapshotTask task : tasks) {
            site.reports.add(job -> Assertions.assertTrue(
                    job.finishTabletSnapshotTask(task, snapshotReport(task, 700, 0))));
        }
        SnapshotTask last = tasks.get(tasks.size() - 1);
        site.duplicateOfLast = job -> Assertions.assertFalse(
                job.finishTabletSnapshotTask(last, snapshotReport(last, 700, 0)));
        return site;
    }

    // RestoreJob.finishRestoreDigestTask: a kept restore in VERIFYING
    private NudgeSite digestSite() {
        NudgeSite site = new NudgeSite();
        site.job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(site.job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        for (RestoreDigestTask task : tasks) {
            String root = task.getPartitionId() == p1().getId() ? ROOT_P1 : ROOT_P2;
            site.reports.add(job -> Assertions.assertTrue(job.finishRestoreDigestTask(task, okReport(root, SIG, 1))));
        }
        RestoreDigestTask last = tasks.get(tasks.size() - 1);
        String lastRoot = last.getPartitionId() == p1().getId() ? ROOT_P1 : ROOT_P2;
        // the task is gone from the job, the report is dropped (and still answers true: remove it from the queue)
        site.duplicateOfLast = job -> Assertions.assertTrue(
                job.finishRestoreDigestTask(last, okReport(lastRoot, SIG, 1)));
        return site;
    }

    // RestoreJob.finishTabletDownloadTask: 2 download tasks of 2 backends in DOWNLOADING. The job has no tablet to
    // download (all kept), so the tasks are put in by hand, in place of the ones downloadSnapshots makes.
    private NudgeSite downloadSite() {
        NudgeSite site = new NudgeSite();
        site.job = atomicKeptJob();
        Map<Long, Long> unfinished = Deencapsulation.getField(site.job, "unfinishedSignatureToId");
        unfinished.clear();
        Deencapsulation.setField(site.job, "state", RestoreJobState.DOWNLOADING);
        List<DownloadTask> tasks = Lists.newArrayList();
        for (int i = 0; i < 2; i++) {
            long beId = CatalogMocker.BACKEND1_ID + i;
            DownloadTask task = new DownloadTask(null, beId, 7001 + i, site.job.getJobId(), db.getId(),
                    Lists.newArrayList());
            unfinished.put(task.getSignature(), beId);
            tasks.add(task);
        }
        for (DownloadTask task : tasks) {
            site.reports.add(job -> Assertions.assertTrue(job.finishTabletDownloadTask(task, downloadReport())));
        }
        DownloadTask last = tasks.get(tasks.size() - 1);
        site.duplicateOfLast = job -> Assertions.assertFalse(job.finishTabletDownloadTask(last, downloadReport()));
        return site;
    }

    private static TFinishTaskRequest downloadReport() {
        TFinishTaskRequest report = new TFinishTaskRequest();
        report.setTaskStatus(new TStatus(TStatusCode.OK));
        report.setDownloadedTabletIds(Lists.newArrayList());
        return report;
    }

    // RestoreJob.finishDirMoveTask: a kept restore in COMMITTING
    private NudgeSite dirMoveSite() {
        NudgeSite site = new NudgeSite();
        site.job = atomicKeptJob();
        List<DirMoveTask> moves = toCommitting(site.job);
        Assertions.assertTrue(moves.size() >= 2, moves.toString());
        TFinishTaskRequest ok = new TFinishTaskRequest();
        ok.setTaskStatus(new TStatus(TStatusCode.OK));
        for (DirMoveTask move : moves) {
            site.reports.add(job -> Assertions.assertTrue(job.finishDirMoveTask(move, ok)));
        }
        DirMoveTask last = moves.get(moves.size() - 1);
        site.duplicateOfLast = job -> Assertions.assertFalse(job.finishDirMoveTask(last, ok));
        return site;
    }

    // Sends the reports of the site to a job of the real handler. The job is a spy whose run() does nothing, so what
    // the nudge does is counted: handler.nudge() (the call of the site) and job.run() (the nudge let through).
    private void sendReports(NudgeSite site, boolean switchOn) throws Exception {
        boolean orig = Config.backup_restore_run_on_task_finish;
        try {
            Config.backup_restore_run_on_task_finish = switchOn;
            Assertions.assertTrue(site.reports.size() >= 2, "the site must have other tasks outstanding");
            BackupHandler handler = Mockito.spy(new BackupHandler(env));
            Mockito.when(env.getBackupHandler()).thenReturn(handler);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            Deencapsulation.setField(handler, "isInit", true);
            RestoreJob job = Mockito.spy(site.job);
            Mockito.doNothing().when(job).run();
            long dbId = job.getDbId();
            long jobId = job.getJobId();
            Deencapsulation.invoke(handler, "addBackupOrRestoreJob", dbId, job);

            // other tasks outstanding: no nudge
            for (int i = 0; i < site.reports.size() - 1; i++) {
                site.reports.get(i).send(job);
                drainNudges(handler);
                Mockito.verify(handler, Mockito.never()).nudge(Mockito.anyLong(), Mockito.anyLong());
                Mockito.verify(job, Mockito.never()).run();
            }
            // the last outstanding task: the site nudges the job once; it is run only with the switch on
            site.reports.get(site.reports.size() - 1).send(job);
            drainNudges(handler);
            Mockito.verify(handler, Mockito.times(1)).nudge(dbId, jobId);
            Mockito.verify(job, Mockito.times(switchOn ? 1 : 0)).run();
            // a repeat of that report: nothing is outstanding by it, no second nudge
            site.duplicateOfLast.send(job);
            drainNudges(handler);
            Mockito.verify(handler, Mockito.times(1)).nudge(Mockito.anyLong(), Mockito.anyLong());
            Mockito.verify(job, Mockito.times(switchOn ? 1 : 0)).run();
        } finally {
            Config.backup_restore_run_on_task_finish = orig;
        }
    }

    @Test
    public void testSnapshotReportNudgesOnlyOnTheLastTask() throws Exception {
        sendReports(snapshotSite(), true);
    }

    @Test
    public void testSnapshotReportDoesNotRunTheJobWhenTheSwitchIsOff() throws Exception {
        sendReports(snapshotSite(), false);
    }

    @Test
    public void testDigestReportNudgesOnlyOnTheLastTask() throws Exception {
        sendReports(digestSite(), true);
    }

    @Test
    public void testDigestReportDoesNotRunTheJobWhenTheSwitchIsOff() throws Exception {
        sendReports(digestSite(), false);
    }

    @Test
    public void testDownloadReportNudgesOnlyOnTheLastTask() throws Exception {
        sendReports(downloadSite(), true);
    }

    @Test
    public void testDownloadReportDoesNotRunTheJobWhenTheSwitchIsOff() throws Exception {
        sendReports(downloadSite(), false);
    }

    @Test
    public void testDirMoveReportNudgesOnlyOnTheLastTask() throws Exception {
        sendReports(dirMoveSite(), true);
    }

    @Test
    public void testDirMoveReportDoesNotRunTheJobWhenTheSwitchIsOff() throws Exception {
        sendReports(dirMoveSite(), false);
    }

    // ---------------------------------------------------------------------------------------------
    // the structure check of a keep by the state token
    // ---------------------------------------------------------------------------------------------

    // the backup table: a copy of test_tbl2 as the backup meta has it
    private OlapTable backupCopy() {
        return tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
    }

    private String structure(OlapTable backupTbl) {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        in.backupOlapTable = backupTbl;
        return RestoreReuseJudge.checkSameStructure(in);
    }

    @Test
    public void testStructureComparesTheColumnsAsTheyAreRead() {
        Assertions.assertNull(structure(backupCopy()));
        // a comment is metadata only
        OlapTable backup = backupCopy();
        backup.getBaseSchema().get(0).setComment("another comment");
        Assertions.assertNull(structure(backup));
        // the default value: a file without the column (added by a light schema change) is read with it
        backup = backupCopy();
        Deencapsulation.setField(backup.getBaseSchema().get(1), "defaultValue", "42");
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));
        // the unique id names the column in the files
        backup = backupCopy();
        backup.getBaseSchema().get(0).setUniqueId(12345);
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));
        // nullable
        backup = backupCopy();
        Column col = backup.getBaseSchema().get(2);
        col.setIsAllowNull(!col.isAllowNull());
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));
    }

    @Test
    public void testStructureComparesTheIndexesAndTheDefinitions() {
        Index inverted = new Index(70001L, "idx_k1", Lists.newArrayList("k1"), IndexType.INVERTED,
                Maps.newHashMap(), "a comment");
        // an index of the table only on one side
        OlapTable backup = backupCopy();
        backup.setIndexes(Lists.newArrayList(inverted.clone()));
        Assertions.assertEquals("STRUCTURE_TABLE_INDEX", structure(backup));
        tbl2.setIndexes(Lists.newArrayList(inverted.clone()));
        try {
            Assertions.assertNull(structure(backup));
            // another comment: the same index
            Index other = inverted.clone();
            other.setComment("another comment");
            backup.setIndexes(Lists.newArrayList(other));
            Assertions.assertNull(structure(backup));
            // another parser: MATCH finds other rows
            Map<String, String> parser = Maps.newHashMap();
            parser.put("parser", "english");
            backup.setIndexes(Lists.newArrayList(new Index(70001L, "idx_k1", Lists.newArrayList("k1"),
                    IndexType.INVERTED, parser, null)));
            Assertions.assertEquals("STRUCTURE_TABLE_INDEX", structure(backup));
            // another id: the BE finds the index files of a kept tablet by it
            backup.setIndexes(Lists.newArrayList(new Index(70002L, "idx_k1", Lists.newArrayList("k1"),
                    IndexType.INVERTED, Maps.newHashMap(), null)));
            Assertions.assertEquals("STRUCTURE_TABLE_INDEX", structure(backup));
        } finally {
            tbl2.setIndexes(Lists.newArrayList());
        }

        // the bloom filter columns
        backup = backupCopy();
        backup.setBloomFilterInfo(Sets.newHashSet("k1"), 0.05);
        Assertions.assertEquals("STRUCTURE_BLOOM_FILTER", structure(backup));

        // the definition of a materialized index: another WHERE
        backup = backupCopy();
        Deencapsulation.setField(backup.getIndexMetaByIndexId(CatalogMocker.TEST_ROLLUP_ID), "defineStmt",
                new OriginStatement("CREATE MATERIALIZED VIEW test_rollup AS SELECT k1, k2, v1 FROM test_tbl2 "
                        + "WHERE k1 > 1", 0));
        Assertions.assertEquals("STRUCTURE_INDEX_DEFINE", structure(backup));

        // the short key column count
        backup = backupCopy();
        Deencapsulation.setField(backup.getIndexMetaByIndexId(backup.getBaseIndexId()), "shortKeyColumnCount",
                (short) (tbl2.getIndexMetaByIndexId(tbl2.getBaseIndexId()).getShortKeyColumnCount() + 1));
        Assertions.assertEquals("STRUCTURE_INDEX_DEFINE", structure(backup));

        // the distribution of the partition
        backup = backupCopy();
        Partition backupPart = backup.getPartition(CatalogMocker.TEST_PARTITION1_NAME);
        Deencapsulation.setField(backupPart, "distributionInfo",
                new RandomDistributionInfo(backupPart.getDistributionInfo().getBucketNum() + 1));
        Assertions.assertEquals("STRUCTURE_DISTRIBUTION", structure(backup));
    }

    // ---------------------------------------------------------------------------------------------
    // the recheck of a keep by the state token before the commit
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testKeptByTokenIsCheckedAgainBeforeTheCommit() {
        BackupJobInfo info = selfBackupJobInfo();
        info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).getPartInfo(CatalogMocker.TEST_PARTITION1_NAME)
                .stateToken = "tk1";
        RestoreJob job = newJob(info, "full");
        p1().setStateToken(new PartitionStateToken("tk1", V1, p1().getVisibleVersionTime()));
        RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
        decision.tableId = tbl2.getId();
        decision.partitionId = p1().getId();
        decision.tableName = tbl2.getName();
        decision.partitionName = p1().getName();
        decision.version = V1;
        decision.kept = true;
        decision.reason = RestoreReuseResult.KEPT_STATE_TOKEN;
        RestoreReuseResult result = new RestoreReuseResult();
        result.addDecision(decision);
        Deencapsulation.setField(job, "reuseResult", result);

        // non-atomic
        Assertions.assertTrue(job.checkKeptPartitions().ok());
        // a schema change job finished since the judgement: the same version, the token is invalidated
        tbl2.invalidatePartitionStateTokens();
        Status st = job.checkKeptPartitions();
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("state token"), st.getErrMsg());
        // an admin operation on a replica taints it
        PartitionStateToken.taint(p1());
        Assertions.assertFalse(job.checkKeptPartitions().ok());

        // atomic: the check under the lock of the table being replaced
        decision.atomic = true;
        st = job.checkAtomicLocalVersions(tbl2);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("The table is not replaced"), st.getErrMsg());
        p1().setStateToken(new PartitionStateToken("tk1", V1, p1().getVisibleVersionTime()));
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        // another token (a write that the version check would also see, here only the token)
        p1().setStateToken(new PartitionStateToken("tk2", V1, p1().getVisibleVersionTime()));
        Assertions.assertFalse(job.checkAtomicLocalVersions(tbl2).ok());

        // a partition kept by its digest is not checked by the token
        decision.reason = RestoreReuseResult.KEPT_DIGEST_VERIFIED;
        tbl2.invalidatePartitionStateTokens();
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        Assertions.assertTrue(job.checkKeptPartitions().ok());
    }

    // ---------------------------------------------------------------------------------------------
    // the state token a restore leaves: the stamp, the cancel, the download
    // ---------------------------------------------------------------------------------------------

    private static boolean writeAndReadFlag(RestoreJob job) {
        try {
            return Deencapsulation.getField(writeAndRead(job), "stampStateTokens");
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private RestoreJob jobWithTokens() {
        BackupJobInfo info = selfBackupJobInfo();
        for (BackupPartitionInfo partInfo : info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).partitions.values()) {
            partInfo.stateToken = "tk1";
        }
        return newJob(info, "full");
    }

    private static RestoreReuseResult.Decision keptDecision(Partition part, String reason) {
        RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
        decision.tableId = CatalogMocker.TEST_TBL2_ID;
        decision.partitionId = part.getId();
        decision.tableName = CatalogMocker.TEST_TBL2_NAME;
        decision.partitionName = part.getName();
        decision.version = V1;
        decision.kept = true;
        decision.reason = reason;
        return decision;
    }

    @Test
    public void testStampOfTheStateToken() {
        RestoreJob job = jobWithTokens();
        RestoreReuseResult result = new RestoreReuseResult();
        // kept by the lineage only, without a digest (restore_reuse_allow_unverified_keep)
        result.addDecision(keptDecision(p2(), RestoreReuseResult.KEPT_L0_ONLY));
        Deencapsulation.setField(job, "reuseResult", result);
        p2().setStateToken(new PartitionStateToken("local", V1, p2().getVisibleVersionTime()));

        // the master did not track the tokens when it committed the job: no name
        job.stampRestoreLineage(db, RESTORE_TIME);
        Assertions.assertTrue(p1().getStateToken().isBad());
        // it did (set by allTabletCommitted on the master, persisted for the replay)
        Deencapsulation.setField(job, "stampStateTokens", true);
        Assertions.assertTrue(writeAndReadFlag(job));
        job.stampRestoreLineage(db, RESTORE_TIME);
        // the backup partition: its token
        Assertions.assertEquals("tk1", PartitionStateToken.effective(p1()));
        // an unverified keep is not proved to be the backup partition
        Assertions.assertNull(PartitionStateToken.effective(p2()));
        Assertions.assertTrue(p2().getStateToken().isBad());

        // a taint is kept, whichever came first
        PartitionStateToken.taint(p1());
        job.stampRestoreLineage(db, RESTORE_TIME);
        Assertions.assertTrue(PartitionStateToken.isTainted(p1()));

        // a load made visible after the version of the backup was set: the name is not bound to it
        p1().setStateToken(null);
        p1().updateVisibleVersionAndTime(V1 + 1, 5000L);
        job.stampRestoreLineage(db, RESTORE_TIME);
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertTrue(p1().getStateToken().isBad());
    }

    @Test
    public void testDownloadClearsTheTaintAndACancelTaintsAgain() {
        RestoreJob job = jobWithTokens();
        versionInfo(job).put(tbl2.getId(), p1().getId(), V1);
        versionInfo(job).put(tbl2.getId(), p2().getId(), V1);
        // p2 is restored by appending the increment to its local data
        RestoreReuseResult result = new RestoreReuseResult();
        RestoreReuseResult.Decision incremental = keptDecision(p2(), RestoreReuseResult.INCREMENTAL_VERIFIED);
        incremental.kept = false;
        incremental.incremental = true;
        result.addDecision(incremental);
        Deencapsulation.setField(job, "reuseResult", result);
        PartitionStateToken.taint(p1());
        PartitionStateToken.taint(p2());

        // the download replaces every replica of p1, not those of p2
        // like the DOWNLOAD journal of the master (logDownloadJournalIfUnchanged): the tables that have a taint to
        // clear are write locked, then cleared
        List<Table> locked = Deencapsulation.invoke(job, "getTablesToClearTaint", db);
        for (Table table : locked) {
            table.writeLock();
        }
        try {
            job.clearTaintOfDownloadedPartitions(locked);
        } finally {
            for (int i = locked.size() - 1; i >= 0; i--) {
                locked.get(i).writeUnlock();
            }
        }
        Assertions.assertFalse(PartitionStateToken.isTainted(p1()));
        Assertions.assertTrue(p1().getStateToken().isBad());
        Assertions.assertTrue(PartitionStateToken.isTainted(p2()));

        // cancelled before the download was logged: nothing is moved, nothing tainted
        p2().setStateToken(null);
        Deencapsulation.setField(job, "state", RestoreJobState.SNAPSHOTING);
        job.replayCancel();
        Assertions.assertFalse(PartitionStateToken.isTainted(p1()));
        Assertions.assertFalse(PartitionStateToken.isTainted(p2()));

        // cancelled after it (a follower has the job in COMMIT then): the tablets may be moved in part
        for (RestoreJobState state : Lists.newArrayList(RestoreJobState.DOWNLOAD, RestoreJobState.COMMIT)) {
            p1().setStateToken(null);
            p2().setStateToken(null);
            RestoreJob cancelled = jobWithTokens();
            versionInfo(cancelled).put(tbl2.getId(), p1().getId(), V1);
            versionInfo(cancelled).put(tbl2.getId(), p2().getId(), V1);
            Deencapsulation.setField(cancelled, "state", state);
            cancelled.replayCancel();
            Assertions.assertTrue(PartitionStateToken.isTainted(p1()), state.name());
            Assertions.assertTrue(PartitionStateToken.isTainted(p2()), state.name());
        }
    }

    // ---------------------------------------------------------------------------------------------
    // the inverted index jobs of the local partitions
    // ---------------------------------------------------------------------------------------------

    // The tasks of an inverted index job (BUILD INDEX, DROP INDEX) change the index files of the replicas of its
    // partition in place, one after the other, whatever the digest of the data or the state token says. A partition
    // that has a job which is not done is downloaded, not kept and not appended to: when it is judged, and again when
    // the decisions are fixed.

    // the partitions of test_tbl2 that have an inverted index job that is not done, as the schema change handler tells
    private void unfinishedIndexJobOn(Partition... partitions) {
        Map<Long, Set<Long>> partitionIds = Maps.newHashMap();
        for (Partition partition : partitions) {
            partitionIds.computeIfAbsent(tbl2.getId(), id -> Sets.newHashSet()).add(partition.getId());
        }
        Mockito.when(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs()).thenReturn(partitionIds);
    }

    @Test
    public void testIndexChangeJobIsAConditionOfTheChains() {
        RestoreReuseJudge.Input in = input(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstReject(in));
        in.indexChangeJobUnfinished = true;
        Assertions.assertEquals(RestoreReuseJudge.INDEX_CHANGE_JOB_UNFINISHED, RestoreReuseJudge.firstReject(in));
        // the conditions before it give the reason of a partition that fails more than one
        in.minPartitionBytes = 1000000;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstReject(in));

        in = incrementalInput(CheckLevel.FULL);
        Assertions.assertNull(RestoreReuseJudge.firstRejectIncremental(in));
        in.indexChangeJobUnfinished = true;
        Assertions.assertEquals(RestoreReuseJudge.INDEX_CHANGE_JOB_UNFINISHED,
                RestoreReuseJudge.firstRejectIncremental(in));
        in.minPartitionBytes = 1000000;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstRejectIncremental(in));
    }

    @Test
    public void testHasUnfinishedIndexChangeJob() {
        Map<Long, Set<Long>> partitionIds = Maps.newHashMap();
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(partitionIds, 1L, 2L));
        partitionIds.put(1L, Sets.newHashSet(2L, 3L));
        Assertions.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(partitionIds, 1L, 2L));
        Assertions.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(partitionIds, 1L, 3L));
        // another partition of the table, or the partition with that id of another table
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(partitionIds, 1L, 4L));
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(partitionIds, 2L, 2L));
    }

    // What is left of a job that a restart of the frontend lost: the jobs are in its memory and not in its image, and
    // the id of the job is pending in the state token of the partition, which is.
    @Test
    public void testHasUnfinishedIndexChangeJobOfAPartitionThatHasTheJobPendingInItsToken() {
        Map<Long, Set<Long>> noJob = Maps.newHashMap();
        Partition part = p1();
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), part));
        PartitionStateToken.addPendingIndexJob(part, 99L);
        Assertions.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), part));
        // the job ends, or is cancelled (and the partition is tainted, which is not a job that is not done)
        PartitionStateToken.invalidateAfterIndexJob(part, 99L);
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), part));
        PartitionStateToken.addPendingIndexJob(part, 99L);
        PartitionStateToken.taintAfterIndexJob(part, 99L);
        Assertions.assertTrue(PartitionStateToken.isTainted(part));
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), part));
        // the jobs that the frontend has are asked as well
        noJob.put(tbl2.getId(), Sets.newHashSet(part.getId()));
        Assertions.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), part));
        // the job of the other partition of the table, and the partition with that id of another table
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId(), p2()));
        Assertions.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJob, tbl2.getId() + 1, part));
    }

    @Test
    public void testPartitionWithAnIndexChangeJobThatTheFrontendLostIsDownloaded() {
        PartitionStateToken.addPendingIndexJob(p1(), 99L);
        assertPartitionWithAnIndexChangeJobIsDownloaded();
    }

    @Test
    public void testPartitionWithAnIndexChangeJobIsDownloaded() {
        unfinishedIndexJobOn(p1());
        assertPartitionWithAnIndexChangeJobIsDownloaded();
    }

    // p1 has an inverted index job that is not done, p2 does not: p2 is the only candidate, and p1 is restored
    private void assertPartitionWithAnIndexChangeJobIsDownloaded() {
        RestoreJob job = prepareJob("full");
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1L,
                (long) result.getRejected().get(RestoreReuseJudge.INDEX_CHANGE_JOB_UNFINISHED));
        Assertions.assertEquals(1, result.getRejected().size(), result.getRejected().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // only p2 is a candidate: the digest of p1 is not asked for
        Assertions.assertEquals(replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertEquals(p2().getId(), task.getPartitionId());
        }
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
        // p1 is restored as it is without the reuse
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(p1()), snapshots.size());
        for (SnapshotTask task : snapshots) {
            Assertions.assertEquals(p1().getId(), task.getPartitionId());
        }
    }

    // the job of the other partition of the table, and the job of the partition with that id of another table, are
    // not the job of the partition
    @Test
    public void testPartitionIsKeptWhenTheIndexChangeJobsAreOfOtherPartitions() {
        Map<Long, Set<Long>> partitionIds = Maps.newHashMap();
        partitionIds.put(tbl2.getId() + 1, Sets.newHashSet(p1().getId(), p2().getId()));
        partitionIds.put(tbl2.getId(), Sets.newHashSet(p1().getId() + 1000, p2().getId() + 1000));
        Mockito.when(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs()).thenReturn(partitionIds);
        RestoreJob job = prepareJob("full");
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(versionInfo(job).isEmpty());
    }

    // the job ends after the partition was judged: it was downloaded, as the decision was made
    @Test
    public void testPartitionIsStillDownloadedWhenTheIndexChangeJobEndsWhileVerifying() {
        unfinishedIndexJobOn(p1());
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        unfinishedIndexJobOn();
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        Assertions.assertFalse(job.getReuseResult().isKept(tbl2.getId(), p1().getId()));
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
    }

    // the job is created after the partition was judged: the table is held in the RESTORE state, which no job can be
    // created for, so this is a guard that is asked again as the replicas are
    @Test
    public void testIndexChangeJobWhileVerifyingChangesTheCandidate() {
        RestoreJob job = prepareJob("full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        Assertions.assertNull(changeOf(job, p1()));
        Assertions.assertNull(changeOf(job, p2()));
        unfinishedIndexJobOn(p1());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, changeOf(job, p1()));
        Assertions.assertNull(changeOf(job, p2()));

        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
    }

    @Test
    public void testPartitionWithAnIndexChangeJobIsNotAppendedTo() {
        unfinishedIndexJobOn(p1());
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        // only p2 is a candidate of the append
        Assertions.assertEquals(replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertEquals(p2().getId(), task.getPartitionId());
        }
        reportPrefix(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getIncrementalPartitions());
        Assertions.assertNotNull(result.getIncremental(tbl2.getId(), p2().getId()));
        Assertions.assertNull(result.getIncremental(tbl2.getId(), p1().getId()));
        // p1 is restored whole: its snapshot is not the empty directory for an increment
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertEquals(task.getPartitionId() == p2().getId(), task.isRestoreIncremental());
        }
    }

    @Test
    public void testIncrementalAppendIsDownloadedWhenAnIndexChangeJobIsNotDoneWhenTheDecisionsAreFixed() {
        RestoreJob job = prepareIncrementalJob("full");
        toVerifying(job);
        reportPrefix(job, newDigestTasks(), Maps.newHashMap());
        unfinishedIndexJobOn(p1());
        waitDigests(job);
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getIncrementalPartitions());
        Assertions.assertNotNull(result.getIncremental(tbl2.getId(), p2().getId()));
        Assertions.assertNull(result.getIncremental(tbl2.getId(), p1().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
    }

    @Test
    public void testAtomicPartitionWithAnIndexChangeJobIsDownloaded() {
        unfinishedIndexJobOn(p1());
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1L,
                (long) result.getRejected().get(RestoreReuseJudge.INDEX_CHANGE_JOB_UNFINISHED));
        Assertions.assertEquals(1, result.getRejected().size(), result.getRejected().toString());
        toVerifying(job);
        List<RestoreDigestTask> tasks = newDigestTasks();
        Assertions.assertEquals(replicasOf(p2()), tasks.size());
        for (RestoreDigestTask task : tasks) {
            Assertions.assertEquals(p2().getId(), task.getPartitionId());
        }
        reportAll(job, tasks, Maps.newHashMap());
        waitDigests(job);
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptAtomicPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        // only the staging partition of p2 is protected and loaded from the local source
        Partition stagingP2 = staging(job).getPartition(p2().getName());
        Assertions.assertEquals(Sets.newHashSet(stagingP2.getId()), job.getLocalSourceStagingPartitions());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertEquals(task.getPartitionId() == stagingP2.getId(), task.isRestoreLocalSource());
        }
    }

    @Test
    public void testAtomicIndexChangeJobWhileVerifyingDownloadsThePartition() {
        RestoreJob job = prepareAtomicJob(selfBackupJobInfo(), "full");
        toVerifying(job);
        reportAll(job, newDigestTasks(), Maps.newHashMap());
        unfinishedIndexJobOn(p1());
        assertOnlyP1IsDownloadedWhenTheBindingChanged(job);
    }

    // ---------------------------------------------------------------------------------------------
    // the tables and the partitions of a restore are fixed by id when the job is prepared
    // ---------------------------------------------------------------------------------------------

    private static final String TOKEN_OF_SINGLE = "token-of-the-only-partition";

    // test_tbl has no partitioning: its only partition has the name of the table, and is renamed with the table
    private OlapTable singleTbl() {
        return (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
    }

    // A backup of test_tbl taken in this cluster, with the state token of its only partition, restored as the alias
    // if there is one.
    private BackupJobInfo singleTblBackupJobInfo(String alias) {
        OlapTable single = singleTbl();
        BackupJobInfo info = new BackupJobInfo();
        info.name = "snapshot_single";
        info.backupTime = BACKUP_TIME;
        info.dbId = db.getId();
        info.dbName = db.getFullName();
        info.success = true;
        info.srcClusterId = SRC_CLUSTER;
        info.tableCommitSeqMap = Maps.newHashMap();
        info.tableCommitSeqMap.put(single.getId(), COMMIT_SEQ);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = single.getId();
        Partition part = single.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        BackupPartitionInfo partInfo = new BackupPartitionInfo();
        partInfo.id = part.getId();
        partInfo.version = part.getVisibleVersion();
        partInfo.stateToken = TOKEN_OF_SINGLE;
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            BackupIndexInfo idxInfo = new BackupIndexInfo();
            idxInfo.id = index.getId();
            idxInfo.schemaHash = single.getSchemaHashByIndexId(index.getId());
            partInfo.indexes.put(single.getIndexNameById(index.getId()), idxInfo);
            for (Tablet tablet : index.getTablets()) {
                idxInfo.sortedTabletInfoList.add(new BackupTabletInfo(tablet.getId(), Lists.newArrayList()));
                idxInfo.tablets.put(tablet.getId(), Lists.newArrayList());
                idxInfo.tabletsOrder.add(tablet.getId());
            }
        }
        tblInfo.partitions.put(part.getName(), partInfo);
        info.backupOlapTableObjects.put(single.getName(), tblInfo);
        if (alias != null) {
            info.setAlias(single.getName(), alias);
        }
        return info;
    }

    private RestoreJob newSingleTblJob(BackupJobInfo info, boolean atomic) {
        OlapTable remoteTbl = singleTbl().selectiveCopy(null, IndexExtState.VISIBLE, true);
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info, false,
                new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, atomic, false, env,
                Repository.KEEP_ON_LOCAL_REPO_ID,
                new BackupMeta(Lists.newArrayList(remoteTbl), Lists.<Resource>newArrayList()));
    }

    private static void assertSingleTblStamped(OlapTable formal, BackupJobInfo info, long restoreTime) {
        Assertions.assertEquals(1, formal.getPartitions().size());
        Partition only = formal.getPartitions().iterator().next();
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertEquals(RestoreJob.buildRestoreLineage(info, tblInfo,
                tblInfo.getPartInfo(CatalogMocker.TEST_SINGLE_PARTITION_NAME), restoreTime),
                only.getRestoreLineage());
        Assertions.assertEquals(TOKEN_OF_SINGLE, PartitionStateToken.effective(only));
        Assertions.assertTrue(formal.getRestoreSource().isSameSource(info.dbId, tblInfo.id));
    }

    private static void forgetStamps(OlapTable table) {
        table.setRestoreSource(null);
        for (Partition part : table.getPartitions()) {
            part.setRestoreLineage(null);
            part.setStateToken(null);
        }
    }

    /**
     * Restore test_tbl, atomically or not, as itself or as an alias: the table of the backup is a table that is new
     * (as the alias) or replaced (as itself), and the name that is set to the table also renames its only partition. The
     * partition is fixed where the job is prepared, by the name that it has in the backup, and is found by that id where
     * the job is committed, and replayed.
     */
    private void restoreSingleTblAndCheckTheStamps(boolean atomic, String alias) throws Exception {
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            OlapTable origin = singleTbl();
            String name = alias == null ? origin.getName() : alias;
            BackupJobInfo info = singleTblBackupJobInfo(alias);
            RestoreJob job = newSingleTblJob(info, atomic);
            Deencapsulation.invoke(job, "checkAndPrepareMeta");
            Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());

            // the new table, which is the staging table of an atomic restore, under the temp name that the job gave it
            OlapTable newTbl = staging(job);
            String tempName = atomic ? RestoreJob.tableAliasWithAtomicRestore(name) : name;
            Assertions.assertEquals(tempName, newTbl.getName());
            Assertions.assertNotEquals(origin.getId(), newTbl.getId());
            // its only partition was renamed with it, and is the partition that the job fixed by its backup name
            Partition newPart = newTbl.getPartitions().iterator().next();
            Assertions.assertEquals(tempName, newPart.getName());
            Map<String, RestoreJob.RestoredOlapTable> fixed = Deencapsulation.getField(job, "restoredOlapTables");
            Assertions.assertEquals(1, fixed.size());
            RestoreJob.RestoredOlapTable restored = fixed.get(CatalogMocker.TEST_TBL_NAME);
            Assertions.assertEquals(newTbl.getId(), restored.getTableId());
            Assertions.assertEquals(1, restored.getPartitionIds().size());
            Assertions.assertEquals(newPart.getId(),
                    (long) restored.getPartitionIds().get(CatalogMocker.TEST_SINGLE_PARTITION_NAME));

            // the job commits: the staging table replaces the table of the name, or the new table is the one of the alias
            Assertions.assertTrue(db.registerTable(newTbl));
            Status st = job.allTabletCommitted(false /* not replay */);
            Assertions.assertTrue(st.ok(), st.toString());
            long restoreTime = job.getFinishedTime();
            OlapTable formal = (OlapTable) db.getTableNullable(name);
            Assertions.assertSame(newTbl, formal);
            Assertions.assertSame(newPart, formal.getPartitions().iterator().next());
            Assertions.assertEquals(name, newPart.getName());
            assertSingleTblStamped(formal, info, restoreTime);
            if (alias != null) {
                // the table that has the name of the table in the backup is not what the job restored
                Assertions.assertSame(origin, singleTbl());
                Assertions.assertNull(origin.getRestoreSource());
                Assertions.assertNull(origin.getPartitions().iterator().next().getRestoreLineage());
            }

            // the follower replays the finished job, from the state before the replace, and stamps the same partition
            RestoreJob finished = writeAndRead(job);
            finished.setEnv(env);
            Assertions.assertNotNull(Deencapsulation.getField(finished, "restoredOlapTables"));
            if (atomic) {
                db.unregisterTable(name);
                formal.setName(tempName);
                Assertions.assertTrue(db.registerTable(formal));
                if (alias == null) {
                    Assertions.assertTrue(db.registerTable(origin));
                }
            }
            forgetStamps(formal);
            finished.replayRun();
            Assertions.assertSame(formal, db.getTableNullable(name));
            assertSingleTblStamped(formal, info, restoreTime);
        } finally {
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testAtomicRestoreOfAnUnpartitionedTableStampsItsOnlyPartition() throws Exception {
        restoreSingleTblAndCheckTheStamps(true, null);
    }

    @Test
    public void testAtomicRestoreOfAnUnpartitionedTableAsAnAliasStampsItsOnlyPartition() throws Exception {
        restoreSingleTblAndCheckTheStamps(true, "test_tbl_alias");
    }

    @Test
    public void testRestoreOfAnUnpartitionedTableAsAnAliasStampsItsOnlyPartition() throws Exception {
        restoreSingleTblAndCheckTheStamps(false, "test_tbl_alias");
    }

    // ---------------------------------------------------------------------------------------------
    // unpartitioned (SinglePartitionInfo) table reuse: state token, logical digest (L0_TABLE),
    // and incremental append, across DUP_KEYS / UNIQUE_KEYS (MoW) and non-atomic / atomic restore
    // ---------------------------------------------------------------------------------------------

    private Partition configureSingleTblForReuse(KeysType keysType, boolean mow, long version) {
        OlapTable single = singleTbl();
        // remove any staging table left by an earlier atomic sub-case
        String atomicName = RestoreJob.tableAliasWithAtomicRestore(single.getName());
        if (db.getTableNullable(atomicName) != null) {
            db.unregisterTable(atomicName);
        }
        Deencapsulation.setField(single, "keysType", keysType);
        single.setEnableUniqueKeyMergeOnWrite(mow);
        single.setState(OlapTableState.NORMAL);
        single.setRestoreSource(null);
        digestAlgo = mow ? 2 : 1;

        Partition part = single.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        part.updateVersionForRestore(version);
        part.setRestoreLineage(null);
        part.setStateToken(null);
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    replica.updateVersionForRestore(version);
                    replica.setDataSize(1000);
                }
            }
        }
        submitted.clear();
        return part;
    }

    private BackupJobInfo singleTblReuseBackupJobInfo(long version, boolean withToken, boolean withDigest,
            boolean withIncremental) {
        OlapTable single = singleTbl();
        BackupJobInfo info = singleTblBackupJobInfo(null);
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(single.getName());
        BackupPartitionInfo partInfo = tblInfo.getPartInfo(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        partInfo.version = version;
        partInfo.stateToken = withToken ? TOKEN_OF_SINGLE : null;
        if (withDigest) {
            for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                for (int pos = 0; pos < idxInfo.tabletsOrder.size(); pos++) {
                    idxInfo.putLogicalDigestAt(pos, LogicalDigestInfo.of(digestAlgo, SIG, ROOT_P1));
                }
            }
        }
        if (withIncremental) {
            info.manifestVersion = BackupJobInfo.MANIFEST_VERSION;
            info.extraInfo = new BackupJobInfo.ExtraInfo();
            info.extraInfo.token = "token";
            BackupJobInfo.ExtraInfo.NetworkAddrss addr = new BackupJobInfo.ExtraInfo.NetworkAddrss();
            addr.ip = "127.0.0.1";
            addr.port = 8040;
            info.extraInfo.beNetworkMap.put(1L, addr);
            for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                idxInfo.manifestRootArray = Lists.newArrayList();
                StringBuilder present = new StringBuilder();
                for (BackupTabletInfo tablet : idxInfo.sortedTabletInfoList) {
                    idxInfo.manifestRootArray.add("m" + tablet.id);
                    present.append('1');
                    info.tabletBeMap.put(tablet.id, 1L);
                    info.tabletSnapshotPathMap.put(tablet.id, "/snapshot/ss");
                }
                idxInfo.prefixDigestPresent = present.toString();
            }
        }
        return info;
    }

    @Test
    public void testUnpartitionedTableKeptByStateTokenNonAtomicAndAtomic() {
        boolean oldTrust = Config.restore_reuse_trust_state_token;
        boolean oldTrack = Config.restore_state_token_track;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_state_token_track = true;
        Config.enable_restore_atomic_reuse = true;
        try {
            for (boolean mow : new boolean[] {false, true}) {
                KeysType keysType = mow ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
                for (boolean atomic : new boolean[] {false, true}) {
                    String tag = (mow ? "mow-" : "dup-") + (atomic ? "atomic" : "non-atomic");
                    OlapTable single = singleTbl();
                    Partition localPart = configureSingleTblForReuse(keysType, mow, V1);
                    localPart.setStateToken(new PartitionStateToken(TOKEN_OF_SINGLE, V1,
                            localPart.getVisibleVersionTime()));

                    BackupJobInfo info = singleTblReuseBackupJobInfo(V1, true /* token */, false /* digest */, false);
                    RestoreJob job = newSingleTblJob(info, atomic);
                    job.setReuseCheckLevel("full");

                    Deencapsulation.invoke(job, "checkAndPrepareMeta");
                    Assertions.assertTrue(job.getStatus().ok(), tag + ": " + job.getStatus());
                    Assertions.assertEquals(RestoreJobState.CREATING, job.getState(), tag);
                    Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(),
                            tag + ": " + job.getReuseResult().getRejected());

                    // Finalize decisions: no digest tasks needed, enters SNAPSHOTING directly with KEPT_STATE_TOKEN.
                    submitted.clear();
                    Deencapsulation.invoke(job, "allReplicasCreated");
                    Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState(), tag);
                    Assertions.assertTrue(digestTasks(submitted).isEmpty(), tag);

                    RestoreReuseResult result = job.getReuseResult();
                    Assertions.assertEquals(1, result.getKeptPartitions(), tag);
                    Assertions.assertEquals(1, result.getDecisions().size(), tag);
                    RestoreReuseResult.Decision decision = result.getDecisions().get(0);
                    Assertions.assertTrue(decision.kept, tag);
                    Assertions.assertEquals(RestoreReuseResult.KEPT_STATE_TOKEN, decision.reason, tag);
                    Assertions.assertEquals(RestoreReuseJudge.L0_TOKEN, decision.l0Path, tag);
                    Assertions.assertEquals(single.getId(), decision.tableId, tag);
                    Assertions.assertEquals(localPart.getId(), decision.partitionId, tag);
                    if (atomic) {
                        OlapTable stagingTbl = staging(job);
                        Partition stagingPart = stagingTbl.getPartitions().iterator().next();
                        Assertions.assertEquals(1, result.getKeptAtomicPartitions(), tag);
                        Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId, tag);
                        Assertions.assertEquals(stagingPart.getId(), decision.stagingPartitionId, tag);
                        List<SnapshotTask> snapshots = snapshotTasks(submitted);
                        Assertions.assertEquals(replicasOf(stagingPart), snapshots.size(), tag);
                        for (SnapshotTask task : snapshots) {
                            Assertions.assertTrue(task.isRestoreLocalSource(), tag);
                            Assertions.assertFalse(task.isRestoreIncremental(), tag);
                            Assertions.assertEquals(stagingPart.getId(), task.getPartitionId(), tag);
                        }
                    } else {
                        Assertions.assertEquals(0, result.getKeptAtomicPartitions(), tag);
                        Assertions.assertTrue(versionInfo(job).isEmpty(), tag);
                    }
                }
            }
        } finally {
            Config.restore_reuse_trust_state_token = oldTrust;
            Config.restore_state_token_track = oldTrack;
        }
    }

    @Test
    public void testUnpartitionedTableReuseByLogicalDigestAndTableLineageNonAtomicAndAtomic() {
        boolean oldTrust = Config.restore_reuse_trust_state_token;
        Config.restore_reuse_trust_state_token = false;
        Config.enable_restore_atomic_reuse = true;
        try {
            for (boolean mow : new boolean[] {false, true}) {
                KeysType keysType = mow ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
                for (boolean atomic : new boolean[] {false, true}) {
                    String tag = (mow ? "mow-" : "dup-") + (atomic ? "atomic" : "non-atomic");
                    OlapTable single = singleTbl();
                    Partition localPart = configureSingleTblForReuse(keysType, mow, V1);
                    // Only table-level RestoreSource (no partition RestoreLineage, no state token):
                    // forces L0_TABLE -> RestoreReuseJudge.sameRange() on SinglePartitionInfo.
                    single.setRestoreSource(new RestoreSource(db.getId(), single.getId(), SRC_CLUSTER));

                    BackupJobInfo info = singleTblReuseBackupJobInfo(V1, false, true /* digest */, false);
                    RestoreJob job = newSingleTblJob(info, atomic);
                    job.setReuseCheckLevel("full");

                    Deencapsulation.invoke(job, "checkAndPrepareMeta");
                    Assertions.assertTrue(job.getStatus().ok(), tag + ": " + job.getStatus());
                    Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(),
                            tag + ": " + job.getReuseResult().getRejected());

                    submitted.clear();
                    toVerifying(job);
                    List<RestoreDigestTask> tasks = newDigestTasks();
                    Assertions.assertEquals(replicasOf(localPart), tasks.size(), tag);
                    for (RestoreDigestTask task : tasks) {
                        Assertions.assertTrue(job.finishRestoreDigestTask(task, okReport(ROOT_P1, SIG, digestAlgo)),
                                tag);
                    }
                    waitDigests(job);
                    Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState(), tag);

                    RestoreReuseResult result = job.getReuseResult();
                    Assertions.assertEquals(1, result.getKeptPartitions(), tag);
                    RestoreReuseResult.Decision decision = result.getDecisions().get(0);
                    Assertions.assertTrue(decision.kept, tag);
                    Assertions.assertEquals(RestoreReuseResult.KEPT_DIGEST_VERIFIED, decision.reason, tag);
                    Assertions.assertEquals(RestoreReuseJudge.L0_TABLE, decision.l0Path, tag);
                    if (atomic) {
                        OlapTable stagingTbl = staging(job);
                        Partition stagingPart = stagingTbl.getPartitions().iterator().next();
                        Assertions.assertEquals(1, result.getKeptAtomicPartitions(), tag);
                        Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId, tag);
                        Assertions.assertEquals(stagingPart.getId(), decision.stagingPartitionId, tag);
                        List<SnapshotTask> snapshots = snapshotTasks(submitted);
                        Assertions.assertEquals(replicasOf(stagingPart), snapshots.size(), tag);
                        for (SnapshotTask task : snapshots) {
                            Assertions.assertTrue(task.isRestoreLocalSource(), tag);
                            Assertions.assertFalse(task.isRestoreIncremental(), tag);
                            Assertions.assertEquals(stagingPart.getId(), task.getPartitionId(), tag);
                        }
                    } else {
                        Assertions.assertTrue(versionInfo(job).isEmpty(), tag);
                    }
                }
            }
        } finally {
            Config.restore_reuse_trust_state_token = oldTrust;
        }
    }

    @Test
    public void testUnpartitionedTableIncrementalAppendNonAtomicAndAtomic() {
        boolean oldTrust = Config.restore_reuse_trust_state_token;
        Config.restore_reuse_trust_state_token = false;
        Config.enable_restore_atomic_reuse = true;
        Config.enable_restore_incremental_append = true;
        try {
            for (boolean mow : new boolean[] {false, true}) {
                KeysType keysType = mow ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
                for (boolean atomic : new boolean[] {false, true}) {
                    String tag = (mow ? "mow-" : "dup-") + (atomic ? "atomic" : "non-atomic");
                    OlapTable single = singleTbl();
                    Partition localPart = configureSingleTblForReuse(keysType, mow, V1);
                    // Table-level relation only, local at V1, backup at V2: exercises L0_TABLE + incremental append.
                    single.setRestoreSource(new RestoreSource(db.getId(), single.getId(), SRC_CLUSTER));

                    BackupJobInfo info = singleTblReuseBackupJobInfo(V2, false, true /* digest */,
                            true /* incremental */);
                    RestoreJob job = newSingleTblJob(info, atomic);
                    job.setReuseCheckLevel("full");

                    Deencapsulation.invoke(job, "checkAndPrepareMeta");
                    Assertions.assertTrue(job.getStatus().ok(), tag + ": " + job.getStatus());
                    Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(),
                            tag + ": " + job.getReuseResult().getRejected());

                    submitted.clear();
                    toVerifying(job);
                    List<RestoreDigestTask> tasks = newDigestTasks();
                    Assertions.assertEquals(replicasOf(localPart), tasks.size(), tag);
                    for (RestoreDigestTask task : tasks) {
                        Assertions.assertNotNull(task.getPrefixSource(), tag);
                        Assertions.assertTrue(job.finishRestoreDigestTask(task, prefixReport("OK")), tag);
                    }
                    waitDigests(job);
                    Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState(), tag);

                    RestoreReuseResult result = job.getReuseResult();
                    Assertions.assertEquals(1, result.getIncrementalPartitions(), tag);
                    RestoreReuseResult.Decision decision = result.getDecisions().get(0);
                    Assertions.assertTrue(decision.incremental, tag);
                    Assertions.assertEquals(RestoreReuseResult.INCREMENTAL_VERIFIED, decision.reason, tag);
                    Assertions.assertEquals(RestoreReuseJudge.L0_TABLE, decision.l0Path, tag);
                    if (atomic) {
                        OlapTable stagingTbl = staging(job);
                        Partition stagingPart = stagingTbl.getPartitions().iterator().next();
                        Assertions.assertEquals(1, result.getIncrementalAtomicPartitions(), tag);
                        Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId, tag);
                        Assertions.assertEquals(stagingPart.getId(), decision.stagingPartitionId, tag);
                        List<SnapshotTask> snapshots = snapshotTasks(submitted);
                        Assertions.assertEquals(replicasOf(stagingPart), snapshots.size(), tag);
                        for (SnapshotTask task : snapshots) {
                            Assertions.assertTrue(task.isRestoreLocalSource(), tag);
                            Assertions.assertTrue(task.isRestoreIncremental(), tag);
                            Assertions.assertEquals(stagingPart.getId(), task.getPartitionId(), tag);
                        }
                    } else {
                        Assertions.assertNotNull(result.getIncremental(single.getId(), localPart.getId()), tag);
                    }
                }
            }
        } finally {
            Config.restore_reuse_trust_state_token = oldTrust;
        }
    }

    @Test
    public void testUnpartitionedJudgeChecksStructureDistributionPartitionTypeAndAtomicBinding() {
        OlapTable single = singleTbl();
        Partition localPart = configureSingleTblForReuse(KeysType.DUP_KEYS, false, V1);
        localPart.setStateToken(new PartitionStateToken(TOKEN_OF_SINGLE, V1, localPart.getVisibleVersionTime()));
        single.setRestoreSource(new RestoreSource(db.getId(), single.getId(), SRC_CLUSTER));

        BackupJobInfo info = singleTblReuseBackupJobInfo(V1, true, true, false);
        BackupOlapTableInfo tblInfo = info.getOlapTableInfo(single.getName());
        BackupPartitionInfo partInfo = tblInfo.getPartInfo(CatalogMocker.TEST_SINGLE_PARTITION_NAME);

        // Renamed staging/backup UNPARTITIONED table matches sameRange and checkSameStructure.
        OlapTable renamedBackup = single.selectiveCopy(null, IndexExtState.VISIBLE, true);
        renamedBackup.setName(RestoreJob.tableAliasWithAtomicRestore(single.getName()));
        Assertions.assertNull(renamedBackup.getPartition(localPart.getName(), false));

        RestoreReuseJudge.Input in = new RestoreReuseJudge.Input();
        in.atomicRestore = false;
        in.level = CheckLevel.FULL;
        in.jobInfo = info;
        in.backupTable = tblInfo;
        in.backupPartition = partInfo;
        in.localDbId = db.getId();
        in.localClusterId = LOCAL_CLUSTER;
        in.localTable = single;
        in.localPartition = localPart;
        in.backupOlapTable = renamedBackup;
        in.localStateToken = TOKEN_OF_SINGLE;
        in.backupStateToken = TOKEN_OF_SINGLE;
        in.minPartitionBytes = 100;
        single.setState(OlapTableState.RESTORE);

        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertEquals(RestoreReuseJudge.L0_TOKEN, in.l0Path);
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseJudge.TABLE_L0.check(in));

        // Different distribution (bucket num) on the sole partition is still caught by checkSameStructure.
        Partition backupPart = renamedBackup.getPartitions().iterator().next();
        Deencapsulation.setField(backupPart, "distributionInfo", new RandomDistributionInfo(16));
        Assertions.assertEquals("STRUCTURE_DISTRIBUTION", RestoreReuseJudge.firstRejectByToken(in));

        // Partitioned backup table vs unpartitioned local table is rejected by sameRange.
        in.backupOlapTable = tbl2;
        Assertions.assertEquals("STRUCTURE_RANGE", RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertEquals(RestoreReuseShadowStats.L0Verdict.PARTITION_MISMATCH,
                RestoreReuseJudge.TABLE_L0.check(in));

        // checkAtomicBinding matches renamed UNPARTITIONED staging table when tablets and replicas are bound,
        // and rejects when staging table has no formal partition.
        OlapTable stagingTbl = single.selectiveCopy(null, IndexExtState.VISIBLE, true);
        stagingTbl.setName(RestoreJob.tableAliasWithAtomicRestore(single.getName()));
        Partition stagingPart = stagingTbl.getPartitions().iterator().next();
        Map<Long, RestoreJob.TabletRef> bases = Maps.newHashMap();
        List<Tablet> localTablets = localPart.getBaseIndex().getTablets();
        List<Tablet> stagingTablets = stagingPart.getBaseIndex().getTablets();
        int schemaHash = single.getSchemaHashByIndexId(single.getBaseIndexId());
        for (int i = 0; i < localTablets.size(); i++) {
            Tablet localTablet = localTablets.get(i);
            Tablet stagingTablet = stagingTablets.get(i);
            List<Replica> localReplicas = localTablet.getReplicas();
            List<Replica> stagingReplicas = stagingTablet.getReplicas();
            for (int j = 0; j < localReplicas.size(); j++) {
                if (j < stagingReplicas.size()) {
                    stagingReplicas.get(j).setBackendId(localReplicas.get(j).getBackendIdWithoutException());
                } else {
                    stagingTablet.addReplica(new Replica(80000L + i * 10L + j,
                            localReplicas.get(j).getBackendIdWithoutException(), schemaHash, ReplicaState.NORMAL));
                }
            }
            bases.put(stagingTablet.getId(), new RestoreJob.TabletRef(localTablet.getId(), schemaHash));
        }
        Assertions.assertNull(RestoreJob.checkAtomicBinding(single, localPart, stagingTbl, bases));
        stagingTbl.dropPartitionAndReserveTablet(stagingPart.getName());
        Assertions.assertEquals("ATOMIC_NOT_BOUND_PARTITION",
                RestoreJob.checkAtomicBinding(single, localPart, stagingTbl, bases));
    }
}
