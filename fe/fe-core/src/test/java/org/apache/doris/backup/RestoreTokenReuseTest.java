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
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.DataSortInfo;
import org.apache.doris.analysis.IndexDef.IndexType;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.backup.Status.ErrCode;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.CatalogRecycleBin;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.task.DownloadTask;
import org.apache.doris.task.ReleaseSnapshotTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.thrift.TCompressionType;
import org.apache.doris.thrift.TDownloadStats;
import org.apache.doris.thrift.TEncryptionAlgorithm;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TRemoteTabletSnapshot;
import org.apache.doris.thrift.TSnapshotRequest;
import org.apache.doris.thrift.TSortType;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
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
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * Partition level reuse of a restore proved by the state token of the partition alone
 * (restore_reuse_trust_state_token): the backup carries the token of each partition and no logical digest, the local
 * partitions have the token and no restore lineage. Covers the non-atomic keep, the atomic keep loaded by the
 * snapshot task, the conditions of the token chain, the capability of the nodes, the recheck before the commit, the
 * persistence, the failure of the tasks of the local source, the token the commit leaves and the nudge of the job.
 * Only what holds both with and without the logical verification is asserted: a partition that is not kept by its
 * token is downloaded, whatever the reason recorded for it.
 */
public class RestoreTokenReuseTest {
    private static final long V1 = 10;
    private static final long BACKUP_TIME = 1700000000000L;
    private static final String TK1 = "token-of-p1";
    private static final String TK2 = "token-of-p2";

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
    private boolean origAtomic;
    private boolean origTrust;
    private boolean origTrack;
    private long origMinBytes;
    private boolean origHidden;
    private boolean origMow;
    private boolean origKeptLoad;
    private boolean origRequireCapability;
    private int origMaxRetry;
    private boolean origMergeIdleTicks;
    private boolean origRunOnTaskFinish;

    @BeforeEach
    public void setUp() throws Exception {
        origEnable = Config.enable_restore_partition_reuse;
        origAtomic = Config.enable_restore_atomic_reuse;
        origTrust = Config.restore_reuse_trust_state_token;
        origTrack = Config.restore_state_token_track;
        origMinBytes = Config.restore_reuse_min_partition_bytes;
        origHidden = Config.restore_reuse_allow_hidden_state_models;
        origMow = Config.restore_reuse_mow;
        origKeptLoad = Config.restore_reuse_kept_load_at_snapshot;
        origRequireCapability = Config.restore_reuse_require_capability;
        origMaxRetry = Config.restore_local_source_task_max_retry;
        origMergeIdleTicks = Config.backup_restore_merge_idle_ticks;
        origRunOnTaskFinish = Config.backup_restore_run_on_task_finish;
        Config.enable_restore_partition_reuse = true;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_state_token_track = true;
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
        // p1 and p2 are at V1, have a size and the state token of the backup partition of the same name, and no
        // restore lineage.
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            part.updateVersionForRestore(V1);
            for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        replica.updateVersionForRestore(V1);
                        replica.setDataSize(1000);
                    }
                }
            }
            setToken(part, tokenOf(part));
        }
    }

    @AfterEach
    public void tearDown() {
        Config.enable_restore_partition_reuse = origEnable;
        Config.enable_restore_atomic_reuse = origAtomic;
        Config.restore_reuse_trust_state_token = origTrust;
        Config.restore_state_token_track = origTrack;
        Config.restore_reuse_min_partition_bytes = origMinBytes;
        Config.restore_reuse_allow_hidden_state_models = origHidden;
        Config.restore_reuse_mow = origMow;
        Config.restore_reuse_kept_load_at_snapshot = origKeptLoad;
        Config.restore_reuse_require_capability = origRequireCapability;
        Config.restore_local_source_task_max_retry = origMaxRetry;
        Config.backup_restore_merge_idle_ticks = origMergeIdleTicks;
        Config.backup_restore_run_on_task_finish = origRunOnTaskFinish;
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

    private static String tokenOf(Partition part) {
        return part.getName().equals(CatalogMocker.TEST_PARTITION1_NAME) ? TK1 : TK2;
    }

    // the token bound to the current visible version of the partition
    private static void setToken(Partition part, String token) {
        part.setStateToken(new PartitionStateToken(token, part.getVisibleVersion(), part.getVisibleVersionTime()));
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

    private static List<Long> tabletIds(Partition part) {
        List<Long> ids = Lists.newArrayList();
        for (MaterializedIndex index : part.getMaterializedIndices(IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                ids.add(tablet.getId());
            }
        }
        return ids;
    }

    // A backup of test_tbl2 taken in this cluster at V1 with the state token of every partition and no logical digest.
    private BackupJobInfo tokenBackupJobInfo() {
        BackupJobInfo info = new BackupJobInfo();
        info.name = "snapshot_v1";
        info.backupTime = BACKUP_TIME;
        info.dbId = db.getId();
        info.dbName = db.getFullName();
        info.success = true;
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = tbl2.getId();
        for (Partition part : tbl2.getPartitions()) {
            BackupPartitionInfo partInfo = new BackupPartitionInfo();
            partInfo.id = part.getId();
            partInfo.version = V1;
            partInfo.stateToken = tokenOf(part);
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
            }
            tblInfo.partitions.put(part.getName(), partInfo);
        }
        info.backupOlapTableObjects.put(tbl2.getName(), tblInfo);
        return info;
    }

    // The backup kept on local: where the snapshot of every tablet is, for the download.
    private BackupJobInfo localTokenBackupJobInfo() {
        BackupJobInfo info = tokenBackupJobInfo();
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

    private static BackupPartitionInfo partInfoOf(BackupJobInfo info, String partitionName) {
        return info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).getPartInfo(partitionName);
    }

    // the backup meta of test_tbl2 with the partitions at V1
    private BackupMeta backupMeta() {
        OlapTable remoteTbl = tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
        for (Partition part : remoteTbl.getPartitions()) {
            part.updateVersionForRestore(V1);
        }
        return new BackupMeta(Lists.newArrayList(remoteTbl), Lists.<Resource>newArrayList());
    }

    private RestoreJob newJob(BackupJobInfo info) {
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false, false,
                false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMeta());
    }

    private RestoreJob newAtomicJob(BackupJobInfo info) {
        return new RestoreJob("restore_label", "2024-01-01 00:00:00", db.getId(), db.getFullName(), info,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false, false, false, false,
                true /* atomic */, false, env, Repository.KEEP_ON_LOCAL_REPO_ID, backupMeta());
    }

    // after checkAndPrepareMeta: CREATING
    private RestoreJob prepare(RestoreJob job) {
        Deencapsulation.invoke(job, "checkAndPrepareMeta");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.CREATING, job.getState());
        return job;
    }

    // A non-atomic restore of the backup onto the existing test_tbl2, up to SNAPSHOTING.
    private RestoreJob toSnapshoting(BackupJobInfo info) {
        RestoreJob job = prepare(newJob(info));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        // nothing to verify by a digest: the candidates are decided when they are selected
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        return job;
    }

    // An atomic restore of the backup of the table itself, up to SNAPSHOTING.
    private RestoreJob atomicToSnapshoting(BackupJobInfo info) {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = prepare(newAtomicJob(info));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        return job;
    }

    // An atomic restore with the reuse off, up to SNAPSHOTING: the staging table is registered under the temp name.
    private RestoreJob atomicToSnapshotingWithTheReuseOff() {
        Config.enable_restore_atomic_reuse = false;
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertNull(job.getReuseResult());
        return job;
    }

    // An atomic restore whose partitions are all kept by their token, up to SNAPSHOTING.
    private RestoreJob atomicKeptJob() {
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        return job;
    }

    private static com.google.common.collect.Table<Long, Long, Long> versionInfo(RestoreJob job) {
        return Deencapsulation.getField(job, "restoredVersionInfo");
    }

    private static RestoreFileMapping fileMapping(RestoreJob job) {
        return Deencapsulation.getField(job, "fileMapping");
    }

    // the staging table of an atomic restore, registered under the temp name
    private OlapTable staging(RestoreJob job) {
        List<org.apache.doris.catalog.Table> restored = Deencapsulation.getField(job, "restoredTbls");
        Assertions.assertEquals(1, restored.size());
        return (OlapTable) restored.get(0);
    }

    private Set<Long> stagingPartitionIds(RestoreJob job, Partition... locals) {
        OlapTable stagingTbl = staging(job);
        Set<Long> ids = Sets.newHashSet();
        for (Partition local : locals) {
            ids.add(stagingTbl.getPartition(local.getName()).getId());
        }
        return ids;
    }

    private static List<SnapshotTask> snapshotTasks(List<AgentTask> tasks) {
        return tasks.stream().filter(t -> t instanceof SnapshotTask).map(t -> (SnapshotTask) t)
                .collect(Collectors.toList());
    }

    private static List<DirMoveTask> moveTasks(List<AgentTask> tasks) {
        return tasks.stream().filter(t -> t instanceof DirMoveTask).map(t -> (DirMoveTask) t)
                .collect(Collectors.toList());
    }

    private static TFinishTaskRequest ok() {
        TFinishTaskRequest report = new TFinishTaskRequest();
        report.setTaskStatus(new TStatus(TStatusCode.OK));
        return report;
    }

    private static TFinishTaskRequest snapshotReport(SnapshotTask task) {
        TFinishTaskRequest report = ok();
        report.setSnapshotPath("/path/snapshot/" + task.getTabletId());
        return report;
    }

    private void finishSnapshots(RestoreJob job, List<SnapshotTask> tasks) {
        for (SnapshotTask task : tasks) {
            Assertions.assertTrue(job.finishTabletSnapshotTask(task, snapshotReport(task)));
        }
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

    // From SNAPSHOTING to COMMITTING (in AgentTaskQueue's place: `submitted`), with the move tasks of the job.
    private List<DirMoveTask> toCommitting(RestoreJob job) {
        finishSnapshots(job, snapshotTasks(submitted));
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, job.getState());
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        submitted.clear();
        job.commit();
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        return moveTasks(submitted);
    }

    private BackupHandler newHandler() {
        BackupHandler handler = new BackupHandler(env);
        Mockito.when(env.getBackupHandler()).thenReturn(handler);
        return handler;
    }

    // the ReuseEstimate column of SHOW RESTORE
    private static String reuseEstimate(RestoreJob job) {
        return job.getFullInfo().stream().filter(x -> x.contains("\"kept_token\"")).findFirst().orElse("");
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
    // non-atomic restore
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testKeepByTokenSkipsSnapshotDownloadAndMove() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        RestoreReuseResult selected = job.getReuseResult();
        Assertions.assertNotNull(selected);
        // decided when selected, the partitions are still overwritten partitions until the meta is prepared
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));

        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(0, result.getDownloadedPartitions());
        Assertions.assertEquals(2, result.countKeptReason(RestoreReuseResult.KEPT_STATE_TOKEN));
        Assertions.assertEquals(2, result.getTokenEqualPartitions());
        Assertions.assertEquals(RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p1())
                + RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p2()), result.getKeptBytesSingleReplica());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.kept);
            Assertions.assertFalse(decision.atomic);
            Assertions.assertFalse(decision.incremental);
            Assertions.assertTrue(decision.tokenEqual);
            Assertions.assertEquals(V1, decision.version);
            Assertions.assertEquals(RestoreReuseResult.KEPT_STATE_TOKEN, decision.reason);
        }
        // nothing to snapshot, download or move
        Assertions.assertTrue(versionInfo(job).isEmpty());
        Assertions.assertTrue(fileMapping(job).getMapping().isEmpty());
        Assertions.assertTrue(submitted.isEmpty(), submitted.toString());
        // the kept partitions keep their token, nothing is protected (a non-atomic restore)
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        // observable
        String estimate = reuseEstimate(job);
        Assertions.assertTrue(estimate.contains("\"kept_partitions\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_token\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"token_equal\":2"), estimate);

        // no move task
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertTrue(moveTasks(submitted).isEmpty());
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());

        // the commit: the versions are untouched, the partitions have the token of the backup
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        for (Partition part : Lists.newArrayList(p1(), p2())) {
            Assertions.assertEquals(V1, part.getVisibleVersion());
            Assertions.assertEquals(tokenOf(part), PartitionStateToken.effective(part));
            Assertions.assertEquals(Partition.PartitionState.NORMAL, part.getState());
            for (Replica replica : part.getBaseIndex().getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(V1, replica.getVersion());
            }
        }
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertEquals(RestoreJobState.FINISHED, job.getState());
    }

    @Test
    public void testOnePartitionOfAnotherTokenDownloadsOnlyThatPartition() {
        // p1 was written since the backup: another token
        setToken(p1(), "another-token");
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        // p1 is restored as usual, p2 is not
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(replicasOf(p1()), fileMapping(job).getMapping().size());
        Assertions.assertTrue(fileMapping(job).getMapping().keySet().stream()
                .allMatch(chain -> chain.getPartId() == p1().getId()));
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(p1()), snapshots.size());
        for (SnapshotTask task : snapshots) {
            Assertions.assertEquals(p1().getId(), task.getPartitionId());
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreKeptLoad());
        }
        // the data of p1 is about to be replaced: no state until the job stamps it; p2 keeps its token
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));

        // only p1 has the move tasks
        finishSnapshots(job, snapshots);
        submitted.clear();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        List<DirMoveTask> moves = moveTasks(submitted);
        Assertions.assertEquals(replicasOf(p1()), moves.size());
        for (DirMoveTask move : moves) {
            Assertions.assertEquals(p1().getId(), move.getPartitionId());
            Assertions.assertFalse(move.isLocalSourceKept());
            Assertions.assertFalse(move.isLocalSourceLoaded());
            Assertions.assertNull(move.getIncrementalRange());
        }
        // the commit: p1 is the backup partition now, with its token
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
    }

    // every partition is restored as without the reuse
    private void assertDownloadsAll(RestoreJob job) {
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertTrue(result == null || result.getKeptPartitions() == 0, String.valueOf(result));
        Assertions.assertEquals(2, versionInfo(job).size());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), fileMapping(job).getMapping().size());
        Assertions.assertEquals(replicasOf(p1()) + replicasOf(p2()), snapshotTasks(submitted).size());
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertNull(PartitionStateToken.effective(p2()));
    }

    @Test
    public void testTokenNotTrustedDownloadsAll() {
        Config.restore_reuse_trust_state_token = false;
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        assertDownloadsAll(job);
        Assertions.assertFalse(reuseEstimate(job).contains("\"kept_token\":1"), reuseEstimate(job));
    }

    @Test
    public void testSwitchOffDownloadsAll() {
        Config.enable_restore_partition_reuse = false;
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        Assertions.assertNull(job.getReuseResult());
        assertDownloadsAll(job);
    }

    @Test
    public void testBackupWithoutTokensDownloadsAll() {
        BackupJobInfo info = tokenBackupJobInfo();
        for (BackupPartitionInfo partInfo : info.getOlapTableInfo(CatalogMocker.TEST_TBL2_NAME).partitions.values()) {
            partInfo.stateToken = null;
        }
        assertDownloadsAll(toSnapshoting(info));
    }

    @Test
    public void testCancelBeforeTheDownloadKeepsTheKeptToken() {
        setToken(p1(), "another-token");
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        Assertions.assertTrue(job.cancel().ok());
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(V1, p2().getVisibleVersion());
        // the kept partition was never touched, the next restore can still keep it
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
        Assertions.assertFalse(PartitionStateToken.isTainted(p1()));
        Assertions.assertFalse(PartitionStateToken.isTainted(p2()));
    }

    // ---------------------------------------------------------------------------------------------
    // the conditions of the token chain
    // ---------------------------------------------------------------------------------------------

    // the backup table: a copy of test_tbl2 as the backup meta has it
    private OlapTable backupCopy() {
        return tbl2.selectiveCopy(null, IndexExtState.VISIBLE, true);
    }

    // p1 restored onto itself, every condition satisfied
    private RestoreReuseJudge.Input tokenInput() {
        BackupJobInfo info = tokenBackupJobInfo();
        RestoreReuseJudge.Input in = new RestoreReuseJudge.Input();
        in.atomicRestore = false;
        in.allowLoad = false;
        in.cloudMode = false;
        in.minPartitionBytes = 100;
        in.backupPartition = partInfoOf(info, CatalogMocker.TEST_PARTITION1_NAME);
        in.localTable = tbl2;
        in.localPartition = p1();
        in.backupOlapTable = backupCopy();
        in.localStateToken = PartitionStateToken.effective(p1());
        in.backupStateToken = in.backupPartition.stateToken;
        tbl2.setState(OlapTableState.RESTORE);
        return in;
    }

    private String structure(OlapTable backupTbl) {
        RestoreReuseJudge.Input in = tokenInput();
        in.backupOlapTable = backupTbl;
        return RestoreReuseJudge.firstRejectByToken(in);
    }

    @Test
    public void testTokenConditions() {
        RestoreReuseJudge.Input in = tokenInput();
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertTrue(RestoreReuseJudge.tokenEqual(in));

        in = tokenInput();
        in.backupStateToken = null;
        Assertions.assertEquals("TOKEN_ABSENT_BACKUP", RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertFalse(RestoreReuseJudge.tokenEqual(in));
        in = tokenInput();
        in.localStateToken = null;
        Assertions.assertEquals("TOKEN_ABSENT_LOCAL", RestoreReuseJudge.firstRejectByToken(in));
        in = tokenInput();
        in.localStateToken = TK2;
        Assertions.assertEquals("TOKEN_MISMATCH", RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertFalse(RestoreReuseJudge.tokenEqual(in));
        // the same token of another version
        in = tokenInput();
        in.backupPartition.version = V1 + 1;
        Assertions.assertEquals("TOKEN_VERSION_MISMATCH", RestoreReuseJudge.firstRejectByToken(in));
        Assertions.assertTrue(RestoreReuseJudge.tokenEqual(in));

        // the effective token of a partition: tainted, invalidated, or bound to another version is none
        PartitionStateToken.taint(p1());
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        setToken(p1(), TK1);
        tbl2.invalidatePartitionStateTokens();
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        setToken(p1(), TK1);
        p1().updateVisibleVersionAndTime(V1 + 1, p1().getVisibleVersionTime() + 1);
        Assertions.assertNull(PartitionStateToken.effective(p1()));
    }

    @Test
    public void testTokenNeedsTheSameStructure() {
        Assertions.assertNull(structure(backupCopy()));
        Assertions.assertEquals("STRUCTURE_UNKNOWN", structure(null));
        // the model
        OlapTable backup = backupCopy();
        Deencapsulation.setField(backup, "keysType", KeysType.UNIQUE_KEYS);
        Assertions.assertEquals("STRUCTURE_MODEL", structure(backup));
        // the partition type and range
        backup = backupCopy();
        Deencapsulation.setField(backup, "partitionInfo", new SinglePartitionInfo());
        Assertions.assertEquals("STRUCTURE_RANGE", structure(backup));
        // the distribution of the partition
        backup = backupCopy();
        Partition backupPart = backup.getPartition(CatalogMocker.TEST_PARTITION1_NAME);
        Deencapsulation.setField(backupPart, "distributionInfo",
                new RandomDistributionInfo(backupPart.getDistributionInfo().getBucketNum() + 1));
        Assertions.assertEquals("STRUCTURE_DISTRIBUTION", structure(backup));
        // an index of the table only on one side
        backup = backupCopy();
        backup.setIndexes(Lists.newArrayList(new Index(70001L, "idx_k1", Lists.newArrayList("k1"),
                IndexType.INVERTED, Maps.newHashMap(), null)));
        Assertions.assertEquals("STRUCTURE_TABLE_INDEX", structure(backup));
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
        // a column: the default value, the unique id, nullable; a comment is metadata only
        backup = backupCopy();
        backup.getBaseSchema().get(0).setComment("another comment");
        Assertions.assertNull(structure(backup));
        backup = backupCopy();
        Deencapsulation.setField(backup.getBaseSchema().get(1), "defaultValue", "42");
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));
        backup = backupCopy();
        backup.getBaseSchema().get(0).setUniqueId(12345);
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));
        backup = backupCopy();
        Column col = backup.getBaseSchema().get(2);
        col.setIsAllowNull(!col.isAllowNull());
        Assertions.assertEquals("STRUCTURE_COLUMN", structure(backup));

        // the indexes and the tablets of the backup partition, as the job info has them
        RestoreReuseJudge.Input in = tokenInput();
        in.backupPartition.indexes.remove(CatalogMocker.TEST_ROLLUP_NAME);
        Assertions.assertEquals("STRUCTURE_INDEX_COUNT", RestoreReuseJudge.firstRejectByToken(in));
        in = tokenInput();
        in.backupPartition.indexes.put("another_rollup",
                in.backupPartition.indexes.remove(CatalogMocker.TEST_ROLLUP_NAME));
        Assertions.assertEquals("STRUCTURE_INDEX_NAME", RestoreReuseJudge.firstRejectByToken(in));
        in = tokenInput();
        in.backupPartition.getIdx(CatalogMocker.TEST_ROLLUP_NAME).sortedTabletInfoList
                .add(new BackupTabletInfo(777777L, Lists.newArrayList()));
        Assertions.assertEquals("STRUCTURE_INDEX_TABLETS", RestoreReuseJudge.firstRejectByToken(in));
    }

    // ---------------------------------------------------------------------------------------------
    // the table properties that land in the meta of a tablet, of an atomic restore
    // ---------------------------------------------------------------------------------------------

    // A change of a table, which may throw as the setters of the table do.
    private interface TableChange {
        void apply(OlapTable table) throws Exception;
    }

    // The reason that p1 of an atomic restore of the table is not kept by its token, if the table of the backup (a
    // copy of the table being replaced) is changed by the change. Null if it is kept.
    private String atomicTabletMeta(TableChange change) throws Exception {
        Config.enable_restore_atomic_reuse = true;
        RestoreReuseJudge.Input in = tokenInput();
        in.atomicRestore = true;
        tbl2.setState(OlapTableState.NORMAL);
        change.apply(in.backupOlapTable);
        return RestoreReuseJudge.firstRejectByToken(in);
    }

    private void assertTabletMeta(String reason, TableChange change) throws Exception {
        Assertions.assertEquals(reason, atomicTabletMeta(change));
    }

    private static BinlogConfig binlog(boolean enable, long ttlSeconds, long maxBytes, long maxHistoryNums) {
        return new BinlogConfig(enable, ttlSeconds, maxBytes, maxHistoryNums);
    }

    // A kept tablet is loaded from the local one and has the meta of the table being replaced, while the table after
    // the atomic restore is the table of the backup: they must have the same table properties that are in the meta of
    // a tablet (what RestoreJob#createReplicas gives to the CreateReplicaTask), or the partition is downloaded.
    @Test
    public void testAtomicTokenNeedsTheSameTabletMetaProperties() throws Exception {
        long ttl = BinlogConfig.TTL_SECONDS;
        long max = BinlogConfig.MAX_BYTES;
        // the same: kept
        Assertions.assertNull(atomicTabletMeta(table -> { }));

        // the binlog config, each of its fields
        assertTabletMeta("TABLET_META_BINLOG", table -> table.setBinlogConfig(binlog(true, ttl, max, max)));
        assertTabletMeta("TABLET_META_BINLOG", table -> table.setBinlogConfig(binlog(false, ttl + 1, max, max)));
        assertTabletMeta("TABLET_META_BINLOG", table -> table.setBinlogConfig(binlog(false, ttl, max - 1, max)));
        assertTabletMeta("TABLET_META_BINLOG", table -> table.setBinlogConfig(binlog(false, ttl, max, max - 1)));

        // the compaction: the policy, each parameter of the time series policy, the switches
        assertTabletMeta("TABLET_META_COMPACTION",
                table -> table.setCompactionPolicy(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionGoalSizeMbytes(
                table.getTimeSeriesCompactionGoalSizeMbytes() + 1));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionFileCountThreshold(
                table.getTimeSeriesCompactionFileCountThreshold() + 1));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionTimeThresholdSeconds(
                table.getTimeSeriesCompactionTimeThresholdSeconds() + 1));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionEmptyRowsetsThreshold(
                table.getTimeSeriesCompactionEmptyRowsetsThreshold() + 1));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionLevelThreshold(
                table.getTimeSeriesCompactionLevelThreshold() + 1));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setDisableAutoCompaction(true));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setEnableSingleReplicaCompaction(true));

        // the others
        assertTabletMeta("TABLET_META_COMPRESSION", table -> table.setCompressionType(TCompressionType.ZSTD));
        assertTabletMeta("TABLET_META_IN_MEMORY", table -> table.setIsInMemory(true));
        assertTabletMeta("TABLET_META_SKIP_WRITE_INDEX", table -> table.setSkipWriteIndexOnLoad(true));
        assertTabletMeta("TABLET_META_VARIANT_FLATTEN_NESTED", table -> table.setVariantEnableFlattenNested(true));
        assertTabletMeta("TABLET_META_ROW_STORE", table -> table.setStoreRowColumn(true));
        assertTabletMeta("TABLET_META_ROW_STORE", table -> table.setRowStorePageSize(table.rowStorePageSize() * 2));
        assertTabletMeta("TABLET_META_ROW_STORE", table -> table.setRowStoreColumns(Lists.newArrayList("k1")));
        assertTabletMeta("TABLET_META_PAGE_SIZE", table -> table.setStoragePageSize(table.storagePageSize() * 2));
        assertTabletMeta("TABLET_META_PAGE_SIZE",
                table -> table.setStorageDictPageSize(table.storageDictPageSize() * 2));
        assertTabletMeta("TABLET_META_INDEX_FILE_FORMAT",
                table -> table.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V1));
        assertTabletMeta("TABLET_META_ENCRYPTION",
                table -> table.setEncryptionAlgorithm(TEncryptionAlgorithm.AES256));
        assertTabletMeta("TABLET_META_STORAGE_POLICY", table -> table.setStoragePolicy("test_policy"));
        assertTabletMeta("TABLET_META_SORT_INFO",
                table -> table.setDataSortInfo(new DataSortInfo(TSortType.ZORDER, 2)));
    }

    // The properties of the table being replaced are the ones that differ: the same comparison, the other way round.
    @Test
    public void testAtomicTokenTabletMetaOfTheTableBeingReplacedIsComparedToo() {
        Config.enable_restore_atomic_reuse = true;
        RestoreReuseJudge.Input in = tokenInput();
        in.atomicRestore = true;
        tbl2.setState(OlapTableState.NORMAL);
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        tbl2.setDisableAutoCompaction(true);
        Assertions.assertEquals("TABLET_META_COMPACTION", RestoreReuseJudge.firstRejectByToken(in));
        tbl2.setDisableAutoCompaction(false);
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        tbl2.setBinlogConfig(binlog(true, BinlogConfig.TTL_SECONDS, BinlogConfig.MAX_BYTES,
                BinlogConfig.MAX_HISTORY_NUMS));
        Assertions.assertEquals("TABLET_META_BINLOG", RestoreReuseJudge.firstRejectByToken(in));
        // both have it: kept
        in.backupOlapTable.setBinlogConfig(binlog(true, BinlogConfig.TTL_SECONDS, BinlogConfig.MAX_BYTES,
                BinlogConfig.MAX_HISTORY_NUMS));
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
    }

    // Values that are not the defaults are no problem if both tables have them.
    @Test
    public void testAtomicTokenKeepsTheTabletsOfTablesWithTheSameNonDefaultProperties() throws Exception {
        tbl2.setBinlogConfig(binlog(true, 100L, 200L, 300L));
        tbl2.setCompactionPolicy(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY);
        tbl2.setTimeSeriesCompactionGoalSizeMbytes(2048L);
        tbl2.setTimeSeriesCompactionLevelThreshold(1L);
        tbl2.setIsInMemory(true);
        tbl2.setDisableAutoCompaction(true);
        tbl2.setCompressionType(TCompressionType.ZSTD);
        tbl2.setStoragePageSize(tbl2.storagePageSize() * 2);
        tbl2.setRowStoreColumns(Lists.newArrayList("k1"));
        tbl2.setDataSortInfo(new DataSortInfo(TSortType.ZORDER, 2));
        Assertions.assertNull(atomicTabletMeta(table -> { }));
        // one of them is not the same any more
        assertTabletMeta("TABLET_META_BINLOG", table -> table.setBinlogConfig(binlog(true, 100L, 200L, 301L)));
        assertTabletMeta("TABLET_META_COMPACTION", table -> table.setTimeSeriesCompactionLevelThreshold(2L));
        assertTabletMeta("TABLET_META_COMPRESSION", table -> table.setCompressionType(TCompressionType.LZ4F));
        assertTabletMeta("TABLET_META_ROW_STORE", table -> table.setRowStoreColumns(Lists.newArrayList("k1", "k2")));
        assertTabletMeta("TABLET_META_SORT_INFO",
                table -> table.setDataSortInfo(new DataSortInfo(TSortType.ZORDER, 3)));
    }

    private static MaterializedIndexMeta baseMeta(OlapTable table) {
        return table.getIndexMetaByIndexId(table.getBaseIndexId());
    }

    // The reason that p1 of an atomic restore is not kept by its token, if the schema version and the max column
    // unique id of the base index are the first two ids on the table being replaced, and the other two on the table of
    // the backup (a copy of it). Null if it is kept.
    private String atomicSchemaIds(int localVersion, int localMaxUniqueId, int backupVersion, int backupMaxUniqueId)
            throws Exception {
        baseMeta(tbl2).setSchemaVersion(localVersion);
        baseMeta(tbl2).setMaxColUniqueId(localMaxUniqueId);
        return atomicTabletMeta(table -> {
            baseMeta(table).setSchemaVersion(backupVersion);
            baseMeta(table).setMaxColUniqueId(backupMaxUniqueId);
        });
    }

    // A kept tablet has the rowsets of the table being replaced, with the schema version and the column unique ids they
    // were written with, and the table after the atomic restore is the table of the backup, whose index meta the next
    // schema change goes on from. The local ones must not be ahead (RestoreReuseJudge#firstSchemaDifference): the
    // compaction of a kept rowset with the ones written after a light schema change would take the schema of the kept
    // one, which has not the column of the change, and the new column would get the unique id of a dropped one.
    @Test
    public void testAtomicTokenNeedsTheLocalSchemaIdsNotAheadOfTheBackup() throws Exception {
        // a column is added and dropped on the table being replaced after the backup: the columns are the same, the
        // schema version and the max column unique id are not. The partition is downloaded.
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION, atomicSchemaIds(2, 4, 0, 3));
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_SCHEMA_VERSION, atomicSchemaIds(1, 3, 0, 3));
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_MAX_COL_UNIQUE_ID, atomicSchemaIds(2, 4, 2, 3));
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_MAX_COL_UNIQUE_ID, atomicSchemaIds(1, 5, 3, 4));
        // the same: kept. The same columns added and dropped in the same order on both sides (CCR) leave the same ids
        Assertions.assertNull(atomicSchemaIds(0, -1, 0, -1));
        Assertions.assertNull(atomicSchemaIds(2, 4, 2, 4));
        // the local ones are behind: every id that the table of the backup gives later is above the local ones: kept
        Assertions.assertNull(atomicSchemaIds(0, 3, 2, 4));
        Assertions.assertNull(atomicSchemaIds(1, 4, 1, 6));
        Assertions.assertNull(atomicSchemaIds(1, 3, 5, 3));
    }

    // The columns of the backup with the same name and another unique id are not the columns of the files: the token
    // chain finds it in the structure, before the table meta, which the other chains (they have no structure) have.
    @Test
    public void testAtomicTokenColumnUniqueIdsMustBeTheSame() throws Exception {
        assertTabletMeta("STRUCTURE_COLUMN", table -> table.getBaseSchema().get(3).setUniqueId(9));
        // the comparison of the table meta alone
        RestoreReuseJudge.Input in = tokenInput();
        in.atomicRestore = true;
        Config.enable_restore_atomic_reuse = true;
        tbl2.setState(OlapTableState.NORMAL);
        Assertions.assertNull(RestoreReuseJudge.firstSchemaDifference(in));
        in.backupOlapTable.getBaseSchema().get(3).setUniqueId(9);
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_UNIQUE_ID,
                RestoreReuseJudge.firstSchemaDifference(in));
        Assertions.assertEquals(RestoreReuseJudge.TABLET_META_COLUMN_UNIQUE_ID,
                RestoreReuseJudge.checkTabletMeta(in));
    }

    // The whole job: the table being replaced is ahead of the backup in the schema ids, so the partitions are
    // downloaded, whose snapshots are made as usual and not from the local tablets.
    @Test
    public void testAtomicPartitionsOfATableAheadOfTheBackupInSchemaIdsAreDownloaded() {
        Config.enable_restore_atomic_reuse = true;
        // the backup meta is a copy of the table as it is now, a column is added and dropped on the table being
        // replaced after it
        RestoreJob job = newAtomicJob(tokenBackupJobInfo());
        baseMeta(tbl2).setSchemaVersion(2);
        baseMeta(tbl2).setMaxColUniqueId(1);
        prepare(job);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        assertAtomicDownloadsAll(job);
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
    }

    // the same job when the ids are the same: both partitions are kept (the index ids of the staging table are not
    // those of the table being replaced, the indexes are matched by name)
    @Test
    public void testAtomicPartitionsOfATableWithTheSameSchemaIdsAreKept() {
        // the backup meta is a copy of the table as it is made, with the ids the table has then
        baseMeta(tbl2).setSchemaVersion(2);
        baseMeta(tbl2).setMaxColUniqueId(1);
        tbl2.getIndexMetaByIndexId(CatalogMocker.TEST_ROLLUP_ID).setSchemaVersion(3);
        RestoreJob job = atomicKeptJob();
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertTrue(job.getReuseResult().getRejected().isEmpty(), job.getReuseResult().toString());
    }

    // A non-atomic restore keeps the table that is restored into: a kept tablet has the meta of that table, which is
    // the table after the restore, so the table of the backup is not compared.
    @Test
    public void testNonAtomicTokenDoesNotCompareTheTabletMetaProperties() {
        RestoreReuseJudge.Input in = tokenInput();
        in.backupOlapTable.setIsInMemory(true);
        in.backupOlapTable.setCompactionPolicy(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY);
        in.backupOlapTable.setBinlogConfig(binlog(true, 1L, 2L, 3L));
        Assertions.assertNull(RestoreReuseJudge.checkTabletMeta(in));
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
    }

    // An atomic restore of a table whose tablets have other properties than the table of the backup downloads the
    // partitions, whose snapshots are made as usual and not from the local tablets.
    @Test
    public void testAtomicPartitionsOfATableWithAnotherTabletMetaAreDownloaded() {
        Config.enable_restore_atomic_reuse = true;
        // the backup meta is a copy of the table as it is now, the table being replaced is changed after it
        RestoreJob job = newAtomicJob(tokenBackupJobInfo());
        tbl2.setIsInMemory(true);
        prepare(job);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        assertAtomicDownloadsAll(job);
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
    }

    // the same job when the table being replaced has the properties of the backup: both partitions are kept
    @Test
    public void testAtomicPartitionsOfATableWithTheSameTabletMetaAreKept() {
        tbl2.setIsInMemory(true);
        tbl2.setCompactionPolicy(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY);
        RestoreJob job = atomicKeptJob();
        Assertions.assertEquals(2, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertFalse(snapshotTasks(submitted).isEmpty());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertTrue(task.isRestoreLocalSource());
        }
    }

    @Test
    public void testTokenSharesTheModeSupportedSizeAndReplicaConditions() {
        // the mode: a non-atomic restore into a table forbidden to write
        RestoreReuseJudge.Input in = tokenInput();
        in.allowLoad = true;
        Assertions.assertEquals("ALLOW_LOAD", RestoreReuseJudge.firstRejectByToken(in));
        in = tokenInput();
        tbl2.setState(OlapTableState.NORMAL);
        Assertions.assertEquals("TABLE_STATE_NORMAL", RestoreReuseJudge.firstRejectByToken(in));
        // atomic: the switch, the binding, the state of the table being replaced
        in = tokenInput();
        in.atomicRestore = true;
        tbl2.setState(OlapTableState.NORMAL);
        Config.enable_restore_atomic_reuse = false;
        Assertions.assertEquals("ATOMIC_RESTORE", RestoreReuseJudge.firstRejectByToken(in));
        Config.enable_restore_atomic_reuse = true;
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        in.allowLoad = true;
        Assertions.assertEquals("ALLOW_LOAD", RestoreReuseJudge.firstRejectByToken(in));
        in.allowLoad = false;
        in.atomicReject = "ATOMIC_NOT_BOUND_REPLICA";
        Assertions.assertEquals("ATOMIC_NOT_BOUND_REPLICA", RestoreReuseJudge.firstRejectByToken(in));
        in.atomicReject = null;
        tbl2.setState(OlapTableState.SCHEMA_CHANGE);
        Assertions.assertEquals("TABLE_STATE_SCHEMA_CHANGE", RestoreReuseJudge.firstRejectByToken(in));

        // supported
        in = tokenInput();
        in.cloudMode = true;
        Assertions.assertEquals("CLOUD_MODE", RestoreReuseJudge.firstRejectByToken(in));
        Deencapsulation.setField(tbl2, "keysType", KeysType.AGG_KEYS);
        Assertions.assertEquals("AGGREGATE_TABLE", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        // unique merge-on-read: only with restore_reuse_allow_hidden_state_models
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(false);
        Config.restore_reuse_allow_hidden_state_models = false;
        Assertions.assertEquals("HIDDEN_STATE_MOR", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        Config.restore_reuse_allow_hidden_state_models = true;
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(tokenInput()));
        // unique merge-on-write: only with restore_reuse_mow, never with a sequence column
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        Config.restore_reuse_mow = false;
        Assertions.assertEquals("HIDDEN_STATE_MOW", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        Config.restore_reuse_mow = true;
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(tokenInput()));
        tbl2.setSequenceMapCol("v1");
        Assertions.assertEquals("HIDDEN_STATE_MOW_SEQUENCE", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        tbl2.setSequenceMapCol(null);
        Deencapsulation.setField(tbl2, "keysType", KeysType.DUP_KEYS);
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(tokenInput()));
        // cooled down to the remote storage
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        Replica cooldown = tablet.getReplicas().get(0);
        tablet.setCooldownConf(cooldown.getId(), 1);
        cooldown.setRemoteDataSize(500);
        try {
            Assertions.assertEquals("REMOTE_STORAGE", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        } finally {
            cooldown.setRemoteDataSize(0);
            tablet.setCooldownConf(-1, -1);
        }
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(tokenInput()));

        // the size
        in = tokenInput();
        in.minPartitionBytes = RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p1()) + 1;
        Assertions.assertEquals("TOO_SMALL", RestoreReuseJudge.firstRejectByToken(in));
        // every replica is healthy at the version of the backup
        Replica behind = p1().getBaseIndex().getTablets().get(0).getReplicas().get(1);
        behind.updateVersionForRestore(V1 - 1);
        Assertions.assertEquals("REPLICA_UNHEALTHY", RestoreReuseJudge.firstRejectByToken(tokenInput()));
        behind.updateVersionForRestore(V1);
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(tokenInput()));
    }

    @Test
    public void testAPartitionNotKeptByItsTokenIsDownloadedByTheJob() {
        // too small: the token is the same, the partition is downloaded
        Config.restore_reuse_min_partition_bytes = RestoreReuseShadowStats.getSingleReplicaLocalDataSize(p1()) + 1;
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        assertDownloadsAll(job);
    }

    // ---------------------------------------------------------------------------------------------
    // the capability of the nodes
    // ---------------------------------------------------------------------------------------------

    private final List<Frontend> frontends = Lists.newArrayList();
    private final List<Backend> aliveBackends = Lists.newArrayList();

    private void frontend(FrontendNodeType role, String host, int capability) {
        Frontend fe = new Frontend(role, host, host, 9010);
        fe.setRestoreReuseCapability(capability);
        frontends.add(fe);
    }

    private void backend(long id, int capability) {
        Backend be = new Backend(id, "be" + id, 9050);
        be.setRestoreReuseCapability(capability);
        be.setAlive(true);
        aliveBackends.add(be);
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

    private void assertMixedVersions(RestoreJob job) {
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertTrue(result.getDecisions().isEmpty());
        Assertions.assertEquals(2L, (long) result.getRejected().get(RestoreJob.MIXED_VERSIONS));
        Assertions.assertEquals(0, result.getKeptPartitions());
        String estimate = reuseEstimate(job);
        Assertions.assertTrue(estimate.contains("\"mixed_versions\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_token\":0"), estimate);
        assertDownloadsAll(job);
    }

    @Test
    public void testAllNodesCapableKeepByToken() {
        mockCluster();
        // the master itself has not been heard from (0), it is this build
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 1);
        frontend(FrontendNodeType.OBSERVER, "fe3", 0);
        backend(1, 1);
        backend(2, 1);
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        Assertions.assertEquals(2, toSnapshoting(tokenBackupJobInfo()).getReuseResult().getKeptPartitions());
    }

    // The state token needs no digest, so a merge-on-write table is kept by it as a duplicate one while a node of
    // version 1 is in the cluster. The partition with another token is downloaded, no digest is asked for.
    @Test
    public void testNodesOfCapability1KeepMowTablesByToken() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 1);
        backend(1, 3);
        backend(2, 1);
        Assertions.assertNotNull(RestoreJob.findNodeWithoutDigestCapability());
        Deencapsulation.setField(tbl2, "keysType", KeysType.UNIQUE_KEYS);
        tbl2.setEnableUniqueKeyMergeOnWrite(true);
        Config.restore_reuse_mow = true;
        BackupJobInfo info = tokenBackupJobInfo();
        setToken(p2(), "another");
        // SNAPSHOTING, not VERIFYING
        Assertions.assertEquals(1, toSnapshoting(info).getReuseResult().getKeptPartitions());
    }

    @Test
    public void testBackendWithoutCapabilityDownloadsAll() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        backend(1, 1);
        backend(2, 0);
        Assertions.assertTrue(RestoreJob.findNodeWithoutReuseCapability().contains("be2"));
        assertMixedVersions(toSnapshoting(tokenBackupJobInfo()));
    }

    @Test
    public void testFollowerWithoutCapabilityDownloadsAll() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        frontend(FrontendNodeType.FOLLOWER, "fe2", 0);
        backend(1, 1);
        Assertions.assertTrue(RestoreJob.findNodeWithoutReuseCapability().contains("fe2"));
        assertMixedVersions(toSnapshoting(tokenBackupJobInfo()));
    }

    @Test
    public void testAtomicWithAnOldBackendDownloadsAll() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        backend(1, 0);
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        Assertions.assertEquals(2L, (long) job.getReuseResult().getRejected().get(RestoreJob.MIXED_VERSIONS));
        Assertions.assertEquals(0, job.getReuseResult().getKeptAtomicPartitions());
        // an old backend would ignore the local source: none is asked for
        Assertions.assertFalse(snapshotTasks(submitted).isEmpty());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreKeptLoad());
        }
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
    }

    @Test
    public void testCapabilityIsNotCheckedIfNotRequired() {
        mockCluster();
        frontend(FrontendNodeType.FOLLOWER, "fe1", 0);
        backend(1, 0);
        Config.restore_reuse_require_capability = false;
        Assertions.assertNull(RestoreJob.findNodeWithoutReuseCapability());
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        Assertions.assertNull(job.getReuseResult().getRejected().get(RestoreJob.MIXED_VERSIONS));
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
    }

    // ---------------------------------------------------------------------------------------------
    // the backends of the replicas of the table being replaced
    // ---------------------------------------------------------------------------------------------

    // The check of the nodes skips the backends that are not alive, and is made once at the start of the job. The
    // snapshot task of the local source is sent to the backend of each replica of the table being replaced, so a
    // partition with a replica on a backend that is not alive, or is not of a version that knows the task, is
    // downloaded: when it is judged, and again when the decisions are fixed.

    // the backend of the replicas on it, as the cluster knows it now
    private void replicaBackend(long id, boolean alive, int capability) {
        Backend be = new Backend(id, "be" + id, 9050);
        be.setRestoreReuseCapability(capability);
        be.setAlive(alive);
        Mockito.when(systemInfo.getBackend(id)).thenReturn(be);
    }

    // no partition keeps its data: the usual snapshots are made, and downloaded
    private void assertAtomicDownloadsAll(RestoreJob job) {
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(0, result.getKeptPartitions());
        Assertions.assertEquals(0, result.getKeptAtomicPartitions());
        Assertions.assertTrue(result.getKeptDecisions().isEmpty());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(snapshotTasks(submitted).isEmpty());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreKeptLoad());
            Assertions.assertFalse(task.toThrift().isSetVersion());
        }
    }

    @Test
    public void testAtomicPartitionsWithAReplicaOnABackendThatIsNotAliveAreDownloaded() {
        // the nodes are not asked about: the backend is just not alive, and the partitions are judged by it
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        assertAtomicDownloadsAll(job);
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
    }

    @Test
    public void testAtomicPartitionsWithAReplicaOnAnUnknownBackendAreDownloaded() {
        Mockito.when(systemInfo.getBackend(CatalogMocker.BACKEND2_ID)).thenReturn(null);
        assertAtomicDownloadsAll(atomicToSnapshoting(tokenBackupJobInfo()));
    }

    @Test
    public void testAtomicPartitionsWithAReplicaOnABackendWithoutTheCapabilityAreDownloaded() {
        replicaBackend(CatalogMocker.BACKEND3_ID, true, 0);
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        assertAtomicDownloadsAll(job);
        Assertions.assertTrue(job.getReuseResult().getDecisions().isEmpty());
    }

    // what the local source needs is the capability 1: the digest and the increment, of 3, are not asked for
    @Test
    public void testAtomicKeepByTokenNeedsTheCapabilityOfTheLocalSourceOfTheBackends() {
        for (long id : new long[] {CatalogMocker.BACKEND1_ID, CatalogMocker.BACKEND2_ID,
                CatalogMocker.BACKEND3_ID}) {
            replicaBackend(id, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        }
        Assertions.assertEquals(2, atomicKeptJob().getReuseResult().getKeptAtomicPartitions());
    }

    @Test
    public void testAtomicCapabilityOfTheBackendsIsNotCheckedIfNotRequired() {
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, true, 0);
        Assertions.assertEquals(2, atomicKeptJob().getReuseResult().getKeptAtomicPartitions());
    }

    // a backend that is not alive can not make the snapshot, the capability is not what it is about
    @Test
    public void testAtomicBackendThatIsNotAliveIsNotAskedEvenIfTheCapabilityIsNotRequired() {
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        assertAtomicDownloadsAll(atomicToSnapshoting(tokenBackupJobInfo()));
    }

    // the non-atomic keep sends no task to the backends of the replicas: they are not looked at
    @Test
    public void testNonAtomicKeepDoesNotLookAtTheBackendsOfTheReplicas() {
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        Assertions.assertEquals(2, toSnapshoting(tokenBackupJobInfo()).getReuseResult().getKeptPartitions());
    }

    @Test
    public void testAtomicKeepIsDownloadedWhenABackendIsNotAliveAnyMoreWhenTheDecisionsAreFixed() {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        // both partitions were judged to keep their data, the backend goes down before the snapshots are asked for
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDecisions().size());
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        Assertions.assertEquals(2, result.getDownloadedPartitions());
        assertAtomicDownloadsAll(job);
        // the reason is shown with the other reasons of a partition downloaded after it was judged
        Assertions.assertTrue(reuseEstimate(job).contains("\"download_other\":2"), reuseEstimate(job));
    }

    @Test
    public void testAtomicKeepIsDownloadedWhenABackendIsOfAnOldVersionWhenTheDecisionsAreFixed() {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        // the backend is started again as an old version
        replicaBackend(CatalogMocker.BACKEND2_ID, true, 0);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        for (RestoreReuseResult.Decision decision : job.getReuseResult().getDecisions()) {
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        assertAtomicDownloadsAll(job);
    }

    @Test
    public void testAtomicKeepByTokenWithKeptLoadDisabledFallsBackOnCapability1BackendAtSelection() {
        // Item 3 (P2): When restore_reuse_kept_load_at_snapshot=false, capability 1 BEs make local-source snapshots
        // returning snapshot_files without download_stats.local_source_tablets, which isLocalSourceSnapshotReport
        // rejects as an ordinary snapshot. Fall back to full download at candidate selection instead of cancelling.
        Config.enable_restore_atomic_reuse = true;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_reuse_kept_load_at_snapshot = false;

        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        RestoreJob selectJob = atomicToSnapshoting(tokenBackupJobInfo());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, selectJob.getState());
        Assertions.assertTrue(selectJob.getReuseResult().getDecisions().isEmpty());
        assertAtomicDownloadsAll(selectJob);
    }

    @Test
    public void testAtomicKeepByTokenWithKeptLoadDisabledFallsBackOnCapability1BackendWhenDecisionsFixed() {
        // BE2 starts at capability 3, downgrades to capability 1 before decisions are fixed -> DOWNLOAD_BACKEND.
        Config.enable_restore_atomic_reuse = true;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_reuse_kept_load_at_snapshot = false;

        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_DIGEST);
        RestoreJob downgradeJob = prepare(newAtomicJob(tokenBackupJobInfo()));
        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        Deencapsulation.invoke(downgradeJob, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, downgradeJob.getState());
        for (RestoreReuseResult.Decision decision : downgradeJob.getReuseResult().getDecisions()) {
            Assertions.assertFalse(decision.kept);
            Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_BACKEND, decision.reason);
        }
        assertAtomicDownloadsAll(downgradeJob);
    }

    @Test
    public void testAtomicKeepByTokenWithKeptLoadEnabledStillKeepsOnCapability1Backend() {
        // Control: with default restore_reuse_kept_load_at_snapshot=true, capability 1 BE still keeps by token.
        Config.enable_restore_atomic_reuse = true;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_reuse_kept_load_at_snapshot = true;

        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        RestoreJob defaultJob = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(defaultJob, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, defaultJob.getState());
        Assertions.assertEquals(2, defaultJob.getReuseResult().getKeptPartitions());
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertFalse(snapshots.isEmpty());
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertTrue(task.isRestoreKeptLoad());
        }
    }

    @Test
    public void testAtomicKeepMidJobKeptLoadToggleStaysConsistentForCapability1Backend() {
        // If restore_reuse_kept_load_at_snapshot is flipped from true to false after candidate selection, the job
        // uses its captured value consistently across decision fixing and snapshot task creation so a capability 1
        // BE is never sent restoreKeptLoad=false unexpectedly.
        Config.enable_restore_atomic_reuse = true;
        Config.restore_reuse_trust_state_token = true;
        Config.restore_reuse_kept_load_at_snapshot = true;

        replicaBackend(CatalogMocker.BACKEND2_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        Config.restore_reuse_kept_load_at_snapshot = false;
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertFalse(snapshots.isEmpty());
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertTrue(task.isRestoreKeptLoad());
        }
    }

    // ---------------------------------------------------------------------------------------------
    // what changed since the candidates were judged, when the decisions are fixed
    // ---------------------------------------------------------------------------------------------

    // Both partitions were judged to keep their data by their token, and p1 is not as it was when the replicas are
    // created and the decisions are fixed: p1 is restored as it is without the reuse, p2 still keeps its data.
    private void assertOnlyP1IsDownloaded(RestoreJob job) {
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getDecisions().size());
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(p1()), snapshots.size());
        for (SnapshotTask task : snapshots) {
            Assertions.assertEquals(p1().getId(), task.getPartitionId());
            Assertions.assertFalse(task.isRestoreLocalSource());
        }
    }

    @Test
    public void testKeepByTokenIsDownloadedWhenThePartitionIsTaintedWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        // an admin operation on a replica of p1: the version and the replicas are as they were
        PartitionStateToken.taint(p1());
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    @Test
    public void testPrepareSnapshotFailsCleanlyWhenReplicaIsMissingAfterDecisionsFixed() {
        // Reuse path (finishVerifying -> prepareAndSendSnapshotTaskForOlapTable): p1 falls back to download and one
        // of its replicas in fileMapping was deleted before snapshot tasks are built. Must fail with NOT_FOUND
        // instead of throwing NPE or transitioning to SNAPSHOTING with empty tasks.
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        PartitionStateToken.taint(p1());
        Tablet firstTablet = p1().getBaseIndex().getTablets().get(0);
        Replica removed = firstTablet.getReplicas().get(0);
        firstTablet.deleteReplica(removed);

        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertEquals(ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assertions.assertTrue(job.getStatus().getErrMsg().contains("replica"), job.getStatus().getErrMsg());
        Assertions.assertNotEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(snapshotTasks(submitted).isEmpty());

        // Restore the deleted replica and table state, then test the direct non-reuse path (allReplicasCreated ->
        // prepareAndSendSnapshotTaskForOlapTable) when a replica disappears before snapshot tasks are built.
        firstTablet.addReplica(removed);
        tbl2.setState(OlapTableState.NORMAL);
        Config.enable_restore_partition_reuse = false;
        RestoreJob directJob = prepare(newJob(tokenBackupJobInfo()));
        firstTablet.deleteReplica(removed);

        Deencapsulation.invoke(directJob, "allReplicasCreated");
        Assertions.assertFalse(directJob.getStatus().ok());
        Assertions.assertEquals(ErrCode.NOT_FOUND, directJob.getStatus().getErrCode());
        Assertions.assertTrue(directJob.getStatus().getErrMsg().contains("replica"),
                directJob.getStatus().getErrMsg());
        Assertions.assertNotEquals(RestoreJobState.SNAPSHOTING, directJob.getState());
        Assertions.assertTrue(snapshotTasks(submitted).isEmpty());
    }

    @Test
    public void testKeepByTokenIsDownloadedWhenTheTokenIsInvalidatedWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        // a change that keeps the version, such as a rollup job that finished
        PartitionStateToken.invalidate(p1());
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    @Test
    public void testKeepByTokenIsDownloadedWhenTheTokenIsAnotherOneWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        setToken(p1(), "another-token");
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    // a load that was committed before the job started and is not published yet: the partition is about to change
    @Test
    public void testKeepByTokenIsDownloadedWhenALoadIsCommittedWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        p1().setNextVersion(V1 + 2);
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    @Test
    public void testAtomicKeepByTokenIsDownloadedWhenAReplicaIsDeletedWhenTheDecisionsAreFixed() {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        // the tablet scheduler drops a replica of the table being replaced after p1 was judged: the others are
        // healthy, but a staging replica is bound to a backend that has no local tablet to read any more
        Tablet tablet = p1().getBaseIndex().getTablets().get(0);
        tablet.deleteReplica(tablet.getReplicas().get(2));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptAtomicPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        // only the staging partition of p2 is protected and loaded from the local source
        Set<Long> stagingP2 = stagingPartitionIds(job, p2());
        Assertions.assertEquals(stagingP2, job.getLocalSourceStagingPartitions());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertEquals(stagingP2.contains(task.getPartitionId()), task.isRestoreLocalSource());
        }
    }

    // ---------------------------------------------------------------------------------------------
    // the inverted index jobs of the local partitions
    // ---------------------------------------------------------------------------------------------

    // The tasks of an inverted index job (BUILD INDEX, DROP INDEX) change the index files of the replicas of its
    // partition in place, whatever its token says, and the job does not taint the partition. A partition that has a
    // job which is not done is downloaded, not kept by its token: when it is judged, and again when the decisions are
    // fixed.

    // the partitions of test_tbl2 that have an inverted index job that is not done, as the schema change handler tells
    private void unfinishedIndexJobOn(Partition... partitions) {
        Map<Long, Set<Long>> partitionIds = Maps.newHashMap();
        for (Partition partition : partitions) {
            partitionIds.computeIfAbsent(tbl2.getId(), id -> Sets.newHashSet()).add(partition.getId());
        }
        Mockito.when(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs()).thenReturn(partitionIds);
    }

    @Test
    public void testIndexChangeJobIsAConditionOfTheTokenChain() {
        RestoreReuseJudge.Input in = tokenInput();
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        in.indexChangeJobUnfinished = true;
        Assertions.assertEquals(RestoreReuseJudge.INDEX_CHANGE_JOB_UNFINISHED,
                RestoreReuseJudge.firstRejectByToken(in));
        // an earlier condition is the reason of the partition that fails more than one
        in.backupStateToken = null;
        Assertions.assertEquals("TOKEN_ABSENT_BACKUP", RestoreReuseJudge.firstRejectByToken(in));
    }

    // both partitions have the token of the backup, and p1 has a job that is not done: it is not a candidate
    @Test
    public void testPartitionWithAnIndexChangeJobIsNotKeptByItsToken() {
        unfinishedIndexJobOn(p1());
        assertOnlyP2IsKeptByItsToken(toSnapshoting(tokenBackupJobInfo()));
    }

    // the frontend does not know the job (it was in its memory and not in its image), and the token of the partition
    // has its id pending, so the token is not in effect and the partition is not kept by it, nor by a digest
    @Test
    public void testPartitionWithAnIndexChangeJobThatTheFrontendLostIsNotKeptByItsToken() {
        PartitionStateToken.addPendingIndexJob(p1(), 99L);
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        assertOnlyP2IsKeptByItsToken(toSnapshoting(tokenBackupJobInfo()));
        // a restore that downloads it as a whole clears the mark as a taint is, see RestoreJobTaintClearTest
        Assertions.assertTrue(PartitionStateToken.hasPendingIndexJob(p1()));
    }

    private void assertOnlyP2IsKeptByItsToken(RestoreJob job) {
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getDecisions().size());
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
            Assertions.assertFalse(task.isRestoreLocalSource());
        }
    }

    // the job of the other partition of the table, and the job of the partition with that id of another table, are
    // not the job of the partition
    @Test
    public void testPartitionIsKeptByItsTokenWhenTheIndexChangeJobsAreOfOtherPartitions() {
        Map<Long, Set<Long>> partitionIds = Maps.newHashMap();
        partitionIds.put(tbl2.getId() + 1, Sets.newHashSet(p1().getId(), p2().getId()));
        partitionIds.put(tbl2.getId(), Sets.newHashSet(p1().getId() + 1000, p2().getId() + 1000));
        Mockito.when(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs()).thenReturn(partitionIds);
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(versionInfo(job).isEmpty());
    }

    // the table is held in the RESTORE state by then, which no job can be created for: this is a guard, asked again as
    // the replicas are
    @Test
    public void testKeepByTokenIsDownloadedWhenAnIndexChangeJobIsNotDoneWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        unfinishedIndexJobOn(p1());
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    // the same for the job that the frontend does not know, whose id is pending in the token of the partition
    @Test
    public void testKeepByTokenIsDownloadedWhenAnIndexChangeJobIsPendingInTheTokenWhenTheDecisionsAreFixed() {
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        PartitionStateToken.addPendingIndexJob(p1(), 99L);
        Deencapsulation.invoke(job, "allReplicasCreated");
        assertOnlyP1IsDownloaded(job);
    }

    @Test
    public void testAtomicPartitionWithAnIndexChangeJobIsNotKeptByItsToken() {
        Config.enable_restore_atomic_reuse = true;
        unfinishedIndexJobOn(p1());
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getDecisions().size());
        Assertions.assertEquals(1, result.getKeptAtomicPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1().getId()));
        // only the staging partition of p2 is protected and loaded from the local source
        Set<Long> stagingP2 = stagingPartitionIds(job, p2());
        Assertions.assertEquals(stagingP2, job.getLocalSourceStagingPartitions());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertEquals(stagingP2.contains(task.getPartitionId()), task.isRestoreLocalSource());
        }
    }

    @Test
    public void testAtomicKeepByTokenIsDownloadedWhenAnIndexChangeJobIsNotDoneWhenTheDecisionsAreFixed() {
        Config.enable_restore_atomic_reuse = true;
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        unfinishedIndexJobOn(p1());
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptAtomicPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(RestoreReuseResult.DOWNLOAD_CHANGED, result.getDecisions().stream()
                .filter(d -> d.partitionId == p1().getId()).findFirst().get().reason);
        Set<Long> stagingP2 = stagingPartitionIds(job, p2());
        Assertions.assertEquals(stagingP2, job.getLocalSourceStagingPartitions());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertEquals(stagingP2.contains(task.getPartitionId()), task.isRestoreLocalSource());
        }
    }

    @Test
    public void testReplicaBackendsAreAConditionOfTheTokenChain() {
        RestoreReuseJudge.Input in = tokenInput();
        Assertions.assertNull(RestoreReuseJudge.firstRejectByToken(in));
        in.replicaBackendReject = RestoreJob.REPLICA_BACKEND_DOWN;
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreReuseJudge.firstRejectByToken(in));
        in.replicaBackendReject = RestoreJob.MIXED_VERSIONS;
        Assertions.assertEquals(RestoreJob.MIXED_VERSIONS, RestoreReuseJudge.firstRejectByToken(in));
        // an earlier condition is the reason of the partition that fails more than one
        in.backupStateToken = null;
        Assertions.assertEquals("TOKEN_ABSENT_BACKUP", RestoreReuseJudge.firstRejectByToken(in));
    }

    @Test
    public void testFindReplicaBackendReject() {
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p2()));
        // not alive
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p2()));
        // gone
        Mockito.when(systemInfo.getBackend(CatalogMocker.BACKEND1_ID)).thenReturn(null);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
        // the capability: the first of the local source
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED - 1);
        Assertions.assertEquals(RestoreJob.MIXED_VERSIONS, RestoreJob.findReplicaBackendReject(p1()));
        replicaBackend(CatalogMocker.BACKEND1_ID, true, RestoreJob.RESTORE_REUSE_CAPABILITY_MIN_REQUIRED);
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        // not required: the backend must be alive still
        Config.restore_reuse_require_capability = false;
        replicaBackend(CatalogMocker.BACKEND1_ID, true, 0);
        Assertions.assertNull(RestoreJob.findReplicaBackendReject(p1()));
        replicaBackend(CatalogMocker.BACKEND1_ID, false, 0);
        Assertions.assertEquals(RestoreJob.REPLICA_BACKEND_DOWN, RestoreJob.findReplicaBackendReject(p1()));
    }

    // ---------------------------------------------------------------------------------------------
    // the recheck before the commit, the persistence
    // ---------------------------------------------------------------------------------------------

    // a non-atomic restore whose partitions are all kept by their token, at the commit
    private RestoreJob keptJobAtCommit() {
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        Assertions.assertEquals(2, job.getReuseResult().getKeptPartitions());
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        return job;
    }

    @Test
    public void testRecheckOfTheVersionBeforeTheCommitFailsTheJob() {
        RestoreJob job = keptJobAtCommit();
        // a write that should never happen
        p2().updateVersionForRestore(V1 + 3);
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("changed from " + V1 + " to " + (V1 + 3)), st.getErrMsg());
        Assertions.assertTrue(st.getErrMsg().contains("p2"), st.getErrMsg());
        // nothing is committed
        Assertions.assertEquals(OlapTableState.RESTORE, tbl2.getState());
        Assertions.assertEquals(V1 + 3, p2().getVisibleVersion());

        // before any tablet is moved
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        submitted.clear();
        job.commit();
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());
        Assertions.assertTrue(moveTasks(submitted).isEmpty());
    }

    @Test
    public void testRecheckOfTheTokenBeforeTheCommitFailsTheJob() {
        RestoreJob job = keptJobAtCommit();
        Assertions.assertTrue(job.checkKeptPartitions().ok());
        // a schema change job finished since the judgement: the same version, the token is invalidated
        tbl2.invalidatePartitionStateTokens();
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("state token"), st.getErrMsg());
        Assertions.assertEquals(OlapTableState.RESTORE, tbl2.getState());
        // an admin operation on a replica taints it
        setToken(p1(), TK1);
        setToken(p2(), TK2);
        Assertions.assertTrue(job.checkKeptPartitions().ok());
        PartitionStateToken.taint(p1());
        Assertions.assertFalse(job.checkKeptPartitions().ok());
        // another token of the same version
        setToken(p1(), TK2);
        Assertions.assertFalse(job.checkKeptPartitions().ok());
        setToken(p1(), TK1);
        Assertions.assertTrue(job.allTabletCommitted(false).ok());
    }

    // p1 is dropped and recovered from the recycle bin. While it was there, an admin operation on a replica of its
    // tablets (they stay in the inverted index) found no partition in the table to taint, so the recovery taints it:
    // its token names nothing, it is downloaded, and p2 is still kept by its token.
    @Test
    public void testPartitionRecoveredFromTheRecycleBinIsNotKeptByItsToken() throws Exception {
        PartitionInfo partitionInfo = tbl2.getPartitionInfo();
        Partition p1 = p1();
        Range<PartitionKey> range = partitionInfo.getItem(p1.getId()).getItems();
        DataProperty dataProperty = partitionInfo.getDataProperty(p1.getId());
        ReplicaAllocation replicaAlloc = partitionInfo.getReplicaAllocation(p1.getId());
        CatalogRecycleBin recycleBin = new CatalogRecycleBin();
        Assertions.assertSame(p1, tbl2.dropPartitionAndReserveTablet(p1.getName()));
        Assertions.assertTrue(recycleBin.recyclePartition(db.getId(), tbl2.getId(), tbl2.getName(), p1, range, null,
                dataProperty, replicaAlloc, false, true));
        recycleBin.replayRecoverPartition(tbl2, p1.getId(), null);
        Assertions.assertSame(p1, p1());
        Assertions.assertTrue(PartitionStateToken.isTainted(p1));
        Assertions.assertNull(PartitionStateToken.effective(p1));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));

        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        Assertions.assertTrue(result.isKept(tbl2.getId(), p2().getId()));
        Assertions.assertFalse(result.isKept(tbl2.getId(), p1.getId()));
        Assertions.assertTrue(versionInfo(job).contains(tbl2.getId(), p1.getId()));
        Assertions.assertFalse(versionInfo(job).contains(tbl2.getId(), p2().getId()));
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(p1), snapshots.size());
        for (SnapshotTask task : snapshots) {
            Assertions.assertEquals(p1.getId(), task.getPartitionId());
            Assertions.assertFalse(task.isRestoreLocalSource());
        }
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
        tbl2.invalidatePartitionStateTokens();
        // the follower trusts the master
        Status st = job.allTabletCommitted(true);
        Assertions.assertTrue(st.ok(), st.toString());
    }

    @Test
    public void testPersistAndReplay() throws Exception {
        setToken(p1(), "another-token");
        RestoreJob job = toSnapshoting(localTokenBackupJobInfo());
        // the DOWNLOAD edit log
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOAD);
        RestoreJob replayed = writeAndRead(job);

        RestoreReuseResult result = replayed.getReuseResult();
        Assertions.assertNotNull(result);
        Assertions.assertEquals(job.getReuseResult().toString(), result.toString());
        Assertions.assertEquals(1, result.getKeptPartitions());
        RestoreReuseResult.Decision kept = result.getKept(tbl2.getId(), p2().getId());
        Assertions.assertNotNull(kept);
        Assertions.assertEquals(RestoreReuseResult.KEPT_STATE_TOKEN, kept.reason);
        Assertions.assertTrue(kept.tokenEqual);
        Assertions.assertEquals(V1, kept.version);
        Assertions.assertTrue(versionInfo(replayed).contains(tbl2.getId(), p1().getId()));
        Assertions.assertFalse(versionInfo(replayed).contains(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(replicasOf(p1()), fileMapping(replayed).getMapping().size());

        // the follower replays it: the token of the partition to download is invalidated, the kept one stays
        setToken(p1(), "another-token");
        p1().setState(Partition.PartitionState.NORMAL);
        replayed.setEnv(env);
        replayed.replayRun();
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));

        // the finished job (the log written at the end) keeps the result and whether the tokens are stamped
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        RestoreJob finished = writeAndRead(job);
        Assertions.assertEquals(RestoreJobState.FINISHED, finished.getState());
        Assertions.assertEquals(1, finished.getReuseResult().getKeptPartitions());
        Assertions.assertTrue((boolean) Deencapsulation.getField(finished, "stampStateTokens"));
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
        // the follower commits the same: the tokens are those of the backup
        p1().setStateToken(null);
        finished.setEnv(env);
        Assertions.assertTrue(finished.allTabletCommitted(true).ok());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
    }

    // The decisions of an atomic restore are looked up by the ids of the staging table: in the job that is read from
    // the journal (what a follower replays) as in the job of the master.
    @Test
    public void testAtomicDecisionsAreFoundByTheStagingIdsAfterTheJobIsReadFromTheJournal() throws Exception {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingTbl = staging(job);
        RestoreJob replayed = writeAndRead(job);
        RestoreReuseResult result = replayed.getReuseResult();
        Assertions.assertEquals(2, result.getKeptAtomicPartitions());
        for (Partition local : Lists.newArrayList(p1(), p2())) {
            long stagingPartitionId = stagingTbl.getPartition(local.getName()).getId();
            RestoreReuseResult.Decision kept = result.getKept(stagingTbl.getId(), stagingPartitionId);
            Assertions.assertNotNull(kept);
            Assertions.assertEquals(local.getId(), kept.partitionId);
            Assertions.assertEquals(job.getReuseResult().getKept(stagingTbl.getId(), stagingPartitionId).toString(),
                    kept.toString());
            Assertions.assertNull(result.getIncremental(stagingTbl.getId(), stagingPartitionId));
            // the ids of the table being replaced are not the ones the tasks work on
            Assertions.assertNull(result.getKept(tbl2.getId(), local.getId()));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // the token the commit leaves: an overwritten partition, a new partition, a new table, an atomic restore
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testTheCommitAdoptsTheTokenOfAnOverwrittenPartition() {
        Config.restore_reuse_trust_state_token = false;
        RestoreJob job = toSnapshoting(tokenBackupJobInfo());
        assertDownloadsAll(job);
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Assertions.assertTrue(job.allTabletCommitted(false).ok());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
    }

    @Test
    public void testTheCommitGivesNoTokenWithoutTheTracking() {
        RestoreJob job = keptJobAtCommit();
        // the master does not track the tokens when it commits the job: no name, the kept ones too
        Config.restore_state_token_track = false;
        Assertions.assertTrue(job.allTabletCommitted(false).ok());
        Assertions.assertNull(PartitionStateToken.effective(p1()));
        Assertions.assertNull(PartitionStateToken.effective(p2()));
        Assertions.assertTrue(p1().getStateToken().isBad());
        Assertions.assertTrue(p2().getStateToken().isBad());
    }

    @Test
    public void testTheCommitAdoptsTheTokenOfANewPartition() throws Exception {
        // p2 of the backup is [20, 30), not in the table: the restore creates it, at the range of the backup
        Column k1 = tbl2.getBaseSchema().get(0);
        tbl2.getPartitionInfo().setItem(CatalogMocker.TEST_PARTITION2_ID, false, new RangePartitionItem(
                Range.closedOpen(PartitionKey.createPartitionKey(Lists.newArrayList(new PartitionValue("20")),
                        Lists.newArrayList(k1)),
                        PartitionKey.createPartitionKey(Lists.newArrayList(new PartitionValue("30")),
                                Lists.newArrayList(k1)))));
        // CatalogMocker does not set them, the new partition is added with those of the backup
        tbl2.getPartitionInfo().setIsInMemory(CatalogMocker.TEST_PARTITION2_ID, false);
        tbl2.getPartitionInfo().setIsMutable(CatalogMocker.TEST_PARTITION2_ID, true);
        Map<Long, Partition> idToPartition = Deencapsulation.getField(tbl2, "idToPartition");
        Map<String, Partition> nameToPartition = Deencapsulation.getField(tbl2, "nameToPartition");
        BackupJobInfo info = tokenBackupJobInfo();
        RestoreJob job = newJob(info);
        Partition p2 = p2();
        idToPartition.remove(p2.getId());
        nameToPartition.remove(p2.getName());
        tbl2.getPartitionInfo().dropPartition(p2.getId());
        prepare(job);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Partition restored = tbl2.getPartition(CatalogMocker.TEST_PARTITION2_NAME);
        Assertions.assertNotNull(restored);
        Assertions.assertNotEquals(p2.getId(), restored.getId());
        // p1 is kept by its token
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        Assertions.assertTrue(job.getReuseResult().isKept(tbl2.getId(), p1().getId()));
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(V1, restored.getVisibleVersion());
        Assertions.assertEquals(TK2, PartitionStateToken.effective(restored));
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
    }

    @Test
    public void testTheCommitAdoptsTheTokenOfANewTable() {
        // test_tbl2 is not in the database: the restore creates it
        db.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertNull(db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        RestoreJob job = prepare(newJob(tokenBackupJobInfo()));
        // nothing to keep: no local partition
        Assertions.assertTrue(job.getReuseResult() == null || job.getReuseResult().getKeptPartitions() == 0);
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        OlapTable created = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertNotNull(created);
        Assertions.assertNotEquals(tbl2.getId(), created.getId());
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Status st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertEquals(2, created.getPartitions().size());
        for (Partition part : created.getPartitions()) {
            Assertions.assertEquals(V1, part.getVisibleVersion());
            Assertions.assertEquals(tokenOf(part), PartitionStateToken.effective(part));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // atomic restore: the partitions of the table being replaced are the source of the data
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testAtomicKeepByTokenFlowToCommit() throws Exception {
        BackupHandler handler = newHandler();
        Config.restore_reuse_kept_load_at_snapshot = true;
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        OlapTable stagingTbl = staging(job);
        Partition stagingP1 = stagingTbl.getPartition(p1().getName());
        Partition stagingP2 = stagingTbl.getPartition(p2().getName());
        // the table being replaced is not touched
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertTrue(versionInfo(job).isEmpty());

        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(2, result.getKeptPartitions());
        Assertions.assertEquals(2, result.getKeptAtomicPartitions());
        Assertions.assertEquals(2, result.countKeptReason(RestoreReuseResult.KEPT_STATE_TOKEN));
        for (RestoreReuseResult.Decision decision : result.getDecisions()) {
            Assertions.assertTrue(decision.kept);
            Assertions.assertTrue(decision.atomic);
            Assertions.assertTrue(decision.tokenEqual);
            // the decision is about the table being replaced, the tasks work on the staging table
            Assertions.assertEquals(tbl2.getId(), decision.tableId);
            Assertions.assertEquals(stagingTbl.getId(), decision.stagingTableId);
            Partition local = tbl2.getPartition(decision.partitionId);
            Assertions.assertEquals(stagingTbl.getPartition(local.getName()).getId(), decision.stagingPartitionId);
            Assertions.assertEquals(V1, decision.version);
        }
        Assertions.assertNotNull(result.getKept(stagingTbl.getId(), stagingP1.getId()));
        Assertions.assertNull(result.getKept(tbl2.getId(), p1().getId()));
        Assertions.assertTrue(result.getKeptAtomicBytesAllReplicas() > 0);
        // the staging partitions are protected from the tablet scheduler
        Assertions.assertEquals(stagingPartitionIds(job, p1(), p2()), job.getLocalSourceStagingPartitions());
        Assertions.assertTrue(job.isLocalSourceStagingPartition(stagingP1.getId()));
        Assertions.assertFalse(job.isLocalSourceStagingPartition(p1().getId()));
        Assertions.assertEquals(Sets.newHashSet(job.getJobId()), handler.getJobsWithLocalSource());

        // the snapshot tasks of the staging tablets load the local tablets at the version of the backup
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertEquals(replicasOf(stagingP1) + replicasOf(stagingP2), snapshots.size());
        List<Long> localTablets = Lists.newArrayList(tabletIds(p1()));
        localTablets.addAll(tabletIds(p2()));
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertTrue(task.isRestoreKeptLoad());
            Assertions.assertEquals(V1, task.getVersion());
            Assertions.assertEquals(stagingTbl.getId(), task.getTableId());
            TSnapshotRequest request = task.toThrift();
            Assertions.assertTrue(request.isRestoreLocalSource());
            Assertions.assertTrue(request.isRestoreKeptLoad());
            Assertions.assertEquals(job.getJobId(), request.getJobId());
            Assertions.assertEquals(V1, request.getVersion());
            Assertions.assertTrue(localTablets.contains(request.getRefTabletId()));
            Assertions.assertNotEquals(task.getTabletId(), request.getRefTabletId());
        }
        finishSnapshots(job, snapshots);

        // nothing is downloaded
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, job.getState());
        submitted.clear();
        Deencapsulation.invoke(job, "downloadSnapshots");
        Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DownloadTask), submitted.toString());
        Deencapsulation.invoke(job, "waitingAllDownloadFinished");
        Assertions.assertEquals(RestoreJobState.COMMIT, job.getState());

        // the move of every staging tablet confirms the load, the request is the plain move
        submitted.clear();
        job.commit();
        List<DirMoveTask> moves = moveTasks(submitted);
        Assertions.assertEquals(replicasOf(stagingP1) + replicasOf(stagingP2), moves.size());
        for (DirMoveTask move : moves) {
            Assertions.assertTrue(move.isLocalSourceKept());
            Assertions.assertTrue(move.isLocalSourceLoaded());
            Assertions.assertNull(move.getIncrementalRange());
            Assertions.assertEquals(job.getJobId(), move.toThrift().getJobId());
        }

        // observable
        String estimate = reuseEstimate(job);
        Assertions.assertTrue(estimate.contains("\"kept_atomic\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_token\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_partitions\":2"), estimate);
        Assertions.assertTrue(estimate.contains("\"kept_atomic_bytes_all_replicas\":"
                + result.getKeptAtomicBytesAllReplicas()), estimate);

        // persisted: the decisions with the staging ids, the protection is rebuilt from them
        RestoreJob replayed = writeAndRead(job);
        RestoreReuseResult.Decision kept = replayed.getReuseResult().getKept(stagingTbl.getId(), stagingP1.getId());
        Assertions.assertNotNull(kept);
        Assertions.assertTrue(kept.atomic);
        Assertions.assertEquals(RestoreReuseResult.KEPT_STATE_TOKEN, kept.reason);
        Assertions.assertEquals(tbl2.getId(), kept.tableId);
        Assertions.assertEquals(p1().getId(), kept.partitionId);
        Assertions.assertEquals(job.getLocalSourceStagingPartitions(), replayed.getLocalSourceStagingPartitions());

        // the commit replaces the table, which is the staging one at the version of the backup
        for (DirMoveTask move : moves) {
            Assertions.assertTrue(job.finishDirMoveTask(move, ok()));
        }
        // an admin operation on a replica of the local p1 after it was judged: the token is not the one it was kept by,
        // the table is not replaced
        PartitionStateToken.taint(p1());
        Status st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("state token"), st.getErrMsg());
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        setToken(p1(), TK1);
        st = job.allTabletCommitted(false);
        Assertions.assertTrue(st.ok(), st.toString());
        OlapTable replaced = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertEquals(stagingTbl.getId(), replaced.getId());
        Assertions.assertEquals(OlapTableState.NORMAL, replaced.getState());
        for (Partition part : replaced.getPartitions()) {
            Assertions.assertEquals(V1, part.getVisibleVersion());
            for (Replica replica : part.getBaseIndex().getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(V1, replica.getVersion());
            }
        }
        // the partitions of the replaced table adopted the tokens of the backup
        Assertions.assertEquals(TK1, PartitionStateToken.effective(replaced.getPartition(stagingP1.getId())));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(replaced.getPartition(stagingP2.getId())));
        Assertions.assertEquals(RestoreJobState.FINISHED, job.getState());
        // done: nothing is protected any more
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    @Test
    public void testAtomicKeptLoadSwitchOffMakesThePlainLocalSnapshot() {
        newHandler();
        Config.restore_reuse_kept_load_at_snapshot = false;
        RestoreJob job = atomicKeptJob();
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertFalse(snapshots.isEmpty());
        for (SnapshotTask task : snapshots) {
            Assertions.assertTrue(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreKeptLoad());
            Assertions.assertFalse(task.toThrift().isSetRestoreKeptLoad());
            Assertions.assertEquals(V1, task.getVersion());
        }
        // the move loads the snapshot: the same request, judged the same way
        for (DirMoveTask move : toCommitting(job)) {
            Assertions.assertTrue(move.isLocalSourceKept());
            Assertions.assertTrue(move.isLocalSourceLoaded());
            Assertions.assertNull(move.getIncrementalRange());
        }
        Assertions.assertTrue(job.cancel().ok());

        // the usual atomic restore has none of it
        Config.enable_restore_atomic_reuse = false;
        submitted.clear();
        RestoreJob plain = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(plain, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, plain.getState());
        Assertions.assertNull(plain.getReuseResult());
        for (SnapshotTask task : snapshotTasks(submitted)) {
            Assertions.assertFalse(task.isRestoreLocalSource());
            Assertions.assertFalse(task.isRestoreKeptLoad());
            Assertions.assertFalse(task.toThrift().isSetVersion());
            // the base tablet is still used by the download, as before
            Assertions.assertTrue(task.toThrift().isSetRefTabletId());
        }
        Assertions.assertTrue(plain.getLocalSourceStagingPartitions().isEmpty());
    }

    @Test
    public void testAtomicPartitionOfAnotherTokenIsDownloaded() {
        newHandler();
        setToken(p2(), "another-token");
        RestoreJob job = atomicToSnapshoting(localTokenBackupJobInfo());
        RestoreReuseResult result = job.getReuseResult();
        Assertions.assertEquals(1, result.getKeptPartitions());
        OlapTable stagingTbl = staging(job);
        Partition stagingP1 = stagingTbl.getPartition(p1().getName());
        Partition stagingP2 = stagingTbl.getPartition(p2().getName());
        Assertions.assertNotNull(result.getKept(stagingTbl.getId(), stagingP1.getId()));
        Assertions.assertNull(result.getKept(stagingTbl.getId(), stagingP2.getId()));
        // only the kept staging partition is protected
        Assertions.assertEquals(Sets.newHashSet(stagingP1.getId()), job.getLocalSourceStagingPartitions());
        // p2 is a plain restore of the staging partition, as it is without partition level reuse
        for (SnapshotTask task : snapshotTasks(submitted)) {
            boolean ofP1 = task.getPartitionId() == stagingP1.getId();
            Assertions.assertEquals(ofP1, task.isRestoreLocalSource());
            Assertions.assertEquals(ofP1, task.getVersion() == V1);
            Assertions.assertTrue(task.toThrift().isSetRefTabletId());
        }
        finishSnapshots(job, snapshotTasks(submitted));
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
                Assertions.assertTrue(tabletIds(stagingP2).contains(remote.getLocalTabletId()));
                remotes++;
            }
        }
        Assertions.assertEquals(replicasOf(stagingP2), remotes);
    }

    @Test
    public void testAtomicNotBoundIsNotKept() {
        RestoreJob job = prepare(newAtomicJobWithReuse());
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
        Map<String, OlapTable> bound = Maps.newHashMap();
        bound.put(CatalogMocker.TEST_TBL2_NAME, stagingTbl);
        // the candidates, every one of them kept by its token
        Pair<Long, Long> keyP1 = Pair.of(tbl2.getId(), p1().getId());
        Pair<Long, Long> keyP2 = Pair.of(tbl2.getId(), p2().getId());
        Assertions.assertEquals(Sets.newHashSet(keyP1, keyP2), job.selectReuseCandidates(db, bound, bases));
        // a table that is not bound (schema changed) keeps nothing
        Assertions.assertTrue(job.selectReuseCandidates(db, Maps.newHashMap(), bases).isEmpty());
        // a staging tablet without the base tablet: only that partition is not kept
        Tablet stagingTablet = stagingTbl.getPartition(p1().getName()).getBaseIndex().getTablets().get(0);
        bases.remove(stagingTablet.getId());
        Assertions.assertEquals(Sets.newHashSet(keyP2), job.selectReuseCandidates(db, bound, bases));
        // the job goes on with it: p1 is downloaded
        Deencapsulation.invoke(job, "allReplicasCreated");
        Assertions.assertEquals(1, job.getReuseResult().getKeptAtomicPartitions());
        Assertions.assertTrue(job.getReuseResult().isKept(tbl2.getId(), p2().getId()));
        Assertions.assertEquals(stagingPartitionIds(job, p2()), job.getLocalSourceStagingPartitions());
    }

    private RestoreJob newAtomicJobWithReuse() {
        Config.enable_restore_atomic_reuse = true;
        return newAtomicJob(tokenBackupJobInfo());
    }

    @Test
    public void testAtomicWriteOrTokenChangeBeforeReplaceFailsAndTheTableIsNotReplaced() {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingTbl = staging(job);
        // the check under the lock of the table being replaced
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        // a write: the version moved
        p1().updateVersionForRestore(V1 + 1);
        Status st = job.checkAtomicLocalVersions(tbl2);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("changed from " + V1 + " to " + (V1 + 1)), st.getErrMsg());
        p1().updateVersionForRestore(V1);
        setToken(p1(), TK1);
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        // a load committed and not published yet
        p2().setNextVersion(V1 + 2);
        Assertions.assertFalse(job.checkAtomicLocalVersions(tbl2).ok());
        p2().setNextVersion(V1 + 1);
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        // a change that keeps the version: the token is invalidated, tainted, or another one
        tbl2.invalidatePartitionStateTokens();
        st = job.checkAtomicLocalVersions(tbl2);
        Assertions.assertFalse(st.ok());
        Assertions.assertTrue(st.getErrMsg().contains("The table is not replaced"), st.getErrMsg());
        setToken(p1(), TK1);
        setToken(p2(), TK2);
        Assertions.assertTrue(job.checkAtomicLocalVersions(tbl2).ok());
        PartitionStateToken.taint(p2());
        Assertions.assertFalse(job.checkAtomicLocalVersions(tbl2).ok());
        setToken(p2(), TK1);
        Assertions.assertFalse(job.checkAtomicLocalVersions(tbl2).ok());

        // the commit: fails before any tablet is moved and before the tables are replaced
        submitted.clear();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMIT);
        job.commit();
        Assertions.assertFalse(job.getStatus().ok());
        Assertions.assertTrue(moveTasks(submitted).isEmpty());
        st = job.allTabletCommitted(false);
        Assertions.assertFalse(st.ok());
        // the table being replaced is still the table of the name
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(stagingTbl, db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
    }

    // Adds a second table to the atomic job: the table of the db (test_tbl) is the origin table, a table registered
    // under the temp name is its staging table, both with a local decision at the version of their partition.
    private OlapTable addSecondAtomicTable(RestoreJob job) {
        return addSecondAtomicTable(job, true);
    }

    // withDecision false: the second table is downloaded as a whole, it keeps nothing
    private OlapTable addSecondAtomicTable(RestoreJob job, boolean withDecision) {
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
        if (!withDecision) {
            return stagingB;
        }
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

    // A restore of the metadata only (an old backup of the metadata only may still have the tokens) creates empty
    // replicas: it gives no token and clears no taint, the same restore of the data does both.
    @Test
    public void testRestoreOfTheMetadataOnlyGivesNoTokenAndClearsNoTaint() {
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        for (BackupContent content : new BackupContent[] {BackupContent.METADATA_ONLY, BackupContent.ALL}) {
            BackupJobInfo info = tokenBackupJobInfo();
            info.content = content;
            RestoreJob job = newJob(info);
            Deencapsulation.setField(job, "stampStateTokens", true);
            setToken(p1(), "another");
            job.stampRestoreLineage(db, 0L);
            Assertions.assertEquals(content == BackupContent.ALL ? TK1 : null, PartitionStateToken.effective(p1()),
                    content.name());

            PartitionStateToken.taint(p1());
            versionInfo(job).put(tbl2.getId(), p1().getId(), V1);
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
            Assertions.assertEquals(content != BackupContent.ALL, PartitionStateToken.isTainted(p1()), content.name());
            setToken(p1(), TK1);
        }
    }

    // A downloaded table of a lower id than the kept one: the replace holds the origin tables in the order of a query
    // that reads both (ascending id), so the query that holds the lower one gets the higher one.
    @Test
    public void testAtomicReplaceLocksTheOriginTablesInTheOrderOfAQuery() throws Exception {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        OlapTable low = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Assertions.assertTrue(low.getId() < tbl2.getId());
        setToken(p1(), TK1);
        setToken(p2(), TK2);

        CountDownLatch lowHeld = new CountDownLatch(1);
        AtomicBoolean gotHigh = new AtomicBoolean(false);
        Thread query = new Thread(() -> {
            low.readLock();
            try {
                lowHeld.countDown();
                // let the replace take the locks it takes before it waits for the lower table
                Thread.sleep(500);
                if (tbl2.tryReadLock(3, TimeUnit.SECONDS)) {
                    gotHigh.set(true);
                    tbl2.readUnlock();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                low.readUnlock();
            }
        });
        query.start();
        Assertions.assertTrue(lowHeld.await(10, TimeUnit.SECONDS));
        Status st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, false);
        query.join();
        Assertions.assertTrue(gotHigh.get(), "the query waited for the kept table held by the replace");
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertSame(stagingA, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(stagingB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Assertions.assertFalse(tbl2.isWriteLockHeldByCurrentThread());
        Assertions.assertFalse(low.isWriteLockHeldByCurrentThread());
    }

    @Test
    public void testAtomicMultiTableCheckedBeforeAnyTableIsReplaced() {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job);
        OlapTable originB = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_NAME);
        Partition partB = originB.getPartitions().iterator().next();
        // a load of the second table is committed and not published yet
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
        Assertions.assertFalse(tbl2.isWriteLockHeldByCurrentThread());
        Assertions.assertFalse(originB.isWriteLockHeldByCurrentThread());

        // the token of the first table changed instead: the second table is not replaced either
        partB.setNextVersion(partB.getVisibleVersion() + 1);
        tbl2.invalidatePartitionStateTokens();
        st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, false);
        Assertions.assertFalse(st.ok());
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(originB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Mockito.verify(env, Mockito.never()).onEraseOlapTable(Mockito.any(OlapTable.class), Mockito.anyBoolean());

        // all checked: all replaced
        setToken(p1(), TK1);
        setToken(p2(), TK2);
        st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, false);
        Assertions.assertTrue(st.ok(), st.toString());
        Assertions.assertSame(stagingA, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(stagingB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Mockito.verify(env).onEraseOlapTable(Mockito.same(tbl2), Mockito.eq(false));
        Mockito.verify(env).onEraseOlapTable(Mockito.same(originB), Mockito.eq(false));
    }

    // The scope of the database lock of the atomic replace. A thread asks for the write lock of the database while the
    // first table is being replaced. The lock is fair, so the thread has it the moment the replace lets go of it, and
    // the number of the tables it finds replaced tells how far the replace held the lock: 1 if it let go after the
    // first table, 2 if it held it to the last.
    private int replacedWhenTheDatabaseLockIsLetGo(RestoreJob job, boolean isReplay, OlapTable stagingA,
            OlapTable stagingB) throws Exception {
        ReentrantReadWriteLock dbLock = Deencapsulation.getField(db, "rwLock");
        AtomicInteger replaced = new AtomicInteger(-1);
        List<Thread> waiters = Lists.newArrayList();
        Mockito.doAnswer(invocation -> {
            if (waiters.isEmpty()) {
                Thread waiter = new Thread(() -> {
                    db.writeLock();
                    try {
                        int count = db.getTableNullable(CatalogMocker.TEST_TBL2_NAME) == stagingA ? 1 : 0;
                        count += db.getTableNullable(CatalogMocker.TEST_TBL_NAME) == stagingB ? 1 : 0;
                        replaced.set(count);
                    } finally {
                        db.writeUnlock();
                    }
                });
                waiters.add(waiter);
                waiter.start();
                // wait until it is queued behind the replace, which holds the lock of the database now
                long deadline = System.currentTimeMillis() + 30000;
                while (!dbLock.hasQueuedThreads() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(1);
                }
            }
            return null;
        }).when(env).onEraseOlapTable(Mockito.any(OlapTable.class), Mockito.anyBoolean());

        Status st = Deencapsulation.invoke(job, "atomicReplaceOlapTables", db, isReplay);
        Assertions.assertTrue(st.ok(), st.toString());
        waiters.get(0).join();
        Assertions.assertSame(stagingA, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertSame(stagingB, db.getTableNullable(CatalogMocker.TEST_TBL_NAME));
        Assertions.assertFalse(db.isWriteLockHeldByCurrentThread());
        Mockito.verify(env, Mockito.times(2)).onEraseOlapTable(Mockito.any(OlapTable.class),
                Mockito.eq(isReplay));
        return replaced.get();
    }

    // The usual atomic restore (the reuse is off) replaces the tables as it did before the reuse: the database lock is
    // taken for one table and let go before the next one.
    @Test
    public void testAtomicReplaceWithTheReuseOffLetsGoOfTheDatabaseLockAfterEachTable() throws Exception {
        RestoreJob job = atomicToSnapshotingWithTheReuseOff();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        Assertions.assertEquals(1, replacedWhenTheDatabaseLockIsLetGo(job, false, stagingA, stagingB));
    }

    // The reuse is on, but no partition is kept (a replica is on a backend that can not make the local snapshot):
    // as the usual restore.
    @Test
    public void testAtomicReplaceThatKeepsNothingLetsGoOfTheDatabaseLockAfterEachTable() throws Exception {
        replicaBackend(CatalogMocker.BACKEND1_ID, false, RestoreJob.RESTORE_REUSE_CAPABILITY_REPORTED);
        RestoreJob job = atomicToSnapshoting(tokenBackupJobInfo());
        assertAtomicDownloadsAll(job);
        Assertions.assertNotNull(job.getReuseResult());
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        Assertions.assertEquals(1, replacedWhenTheDatabaseLockIsLetGo(job, false, stagingA, stagingB));
    }

    // A partition that keeps local data: the database lock is held to the last table, the ones without local data
    // included.
    @Test
    public void testAtomicReplaceThatKeepsLocalDataHoldsTheDatabaseLockToTheLastTable() throws Exception {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        setToken(p1(), TK1);
        setToken(p2(), TK2);
        Assertions.assertEquals(2, replacedWhenTheDatabaseLockIsLetGo(job, false, stagingA, stagingB));
    }

    // The replay locks as the master does, the decisions are in the journal of the job. It does not check the versions
    // of the partitions: the master did.
    @Test
    public void testAtomicReplayLocksTheDatabaseAsTheMasterDoes() throws Exception {
        RestoreJob job = atomicKeptJob();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        p1().updateVersionForRestore(V1 + 1);
        Assertions.assertEquals(2, replacedWhenTheDatabaseLockIsLetGo(job, true, stagingA, stagingB));
    }

    @Test
    public void testAtomicReplayWithoutLocalDataLetsGoOfTheDatabaseLockAfterEachTable() throws Exception {
        RestoreJob job = atomicToSnapshotingWithTheReuseOff();
        OlapTable stagingA = staging(job);
        OlapTable stagingB = addSecondAtomicTable(job, false);
        Assertions.assertEquals(1, replacedWhenTheDatabaseLockIsLetGo(job, true, stagingA, stagingB));
    }

    @Test
    public void testAtomicCancelReleasesTheLocalSnapshotsAndKeepsTheTable() {
        BackupHandler handler = newHandler();
        RestoreJob job = atomicKeptJob();
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        finishSnapshots(job, snapshots);
        Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
        submitted.clear();
        job.cancel();
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        // every snapshot, the ones made from the local tablets too, is released
        Assertions.assertEquals(snapshots.size(),
                submitted.stream().filter(t -> t instanceof ReleaseSnapshotTask).count());
        // the table being replaced is as before, the staging table is gone, nothing is protected
        Assertions.assertEquals(V1, p1().getVisibleVersion());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertFalse(tbl2.isInAtomicRestore());
        Assertions.assertNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertFalse(handler.hasJobsWithLocalSource());
    }

    // ---------------------------------------------------------------------------------------------
    // the failure of the tasks of the local source
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testNotRetryableKeptLoadSnapshotCancelsAtOnce() {
        newHandler();
        RestoreJob job = atomicKeptJob();
        SnapshotTask task = snapshotTasks(submitted).get(0);
        failed(task, 1);
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.INTERNAL_ERROR,
                "(127.0.0.1)[INTERNAL_ERROR]" + RestoreJob.RESTORE_NOT_RETRYABLE + " another job loaded it")));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue(job.getStatus().getErrMsg().contains(RestoreJob.RESTORE_NOT_RETRYABLE),
                job.getStatus().getErrMsg());
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
    }

    @Test
    public void testOtherKeptLoadSnapshotErrorsCancelAfterTheMaxRetry() {
        newHandler();
        Config.restore_local_source_task_max_retry = 2;
        RestoreJob job = atomicKeptJob();
        SnapshotTask task = snapshotTasks(submitted).get(0);
        for (int i = 1; i <= 2; i++) {
            failed(task, 1);
            Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.INTERNAL_ERROR, "boom")));
            Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState(), "failure " + i);
        }
        // a failure to obtain the locks is not counted: it is taken back
        failed(task, 1);
        Assertions.assertEquals(3, task.getFailedTimes());
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.OBTAIN_LOCK_FAILED, "locks")));
        Assertions.assertEquals(2, task.getFailedTimes());
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        failed(task, 1);
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, failure(TStatusCode.INTERNAL_ERROR, "boom")));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        Assertions.assertTrue(job.getStatus().getErrMsg().contains("boom"), job.getStatus().getErrMsg());
    }

    // A backend that does not know restore_local_source and restore_kept_load (it was rolled back to an old version
    // after the job decided to keep the local data) makes the ordinary snapshot of the tablet it is asked for, with
    // its files and none of the stats of the local source. It is neither the snapshot of the local tablet nor the
    // empty one of the loaded tablet, and the job would commit what is not the backup: it is cancelled.
    private static TFinishTaskRequest ordinarySnapshotReport(SnapshotTask task) {
        TFinishTaskRequest report = snapshotReport(task);
        report.setSnapshotFiles(Lists.newArrayList("10001.hdr", "0-9_0_9_abcd_0.dat"));
        return report;
    }

    @Test
    public void testKeptLoadSnapshotAnsweredByAnOrdinarySnapshotCancelsTheJob() {
        newHandler();
        RestoreJob job = atomicKeptJob();
        SnapshotTask task = snapshotTasks(submitted).get(0);
        Assertions.assertTrue(task.isRestoreKeptLoad());
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, ordinarySnapshotReport(task)));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        String errMsg = job.getStatus().getErrMsg();
        Assertions.assertTrue(errMsg.contains("restore_local_source and restore_kept_load"), errMsg);
        Assertions.assertTrue(errMsg.contains("backend " + task.getBackendId()), errMsg);
        Assertions.assertTrue(errMsg.contains("tablet " + task.getTabletId()), errMsg);
        Assertions.assertTrue(errMsg.contains("ordinary snapshot of 2 files"), errMsg);
        // the table being replaced is as before, the staging table is gone, nothing is protected
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
        Assertions.assertNull(db.getTableNullable(RestoreJob.tableAliasWithAtomicRestore(
                CatalogMocker.TEST_TBL2_NAME)));
        Assertions.assertEquals(OlapTableState.NORMAL, tbl2.getState());
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
        Assertions.assertEquals(TK2, PartitionStateToken.effective(p2()));
    }

    // the plain snapshot of the local tablet: the backend is asked for the files only, and is expected to know it
    @Test
    public void testLocalSnapshotAnsweredByAnOrdinarySnapshotCancelsTheJob() {
        newHandler();
        Config.restore_reuse_kept_load_at_snapshot = false;
        RestoreJob job = atomicKeptJob();
        SnapshotTask task = snapshotTasks(submitted).get(0);
        Assertions.assertTrue(task.isRestoreLocalSource());
        Assertions.assertFalse(task.isRestoreKeptLoad());
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, ordinarySnapshotReport(task)));
        Assertions.assertEquals(RestoreJobState.CANCELLED, job.getState());
        String errMsg = job.getStatus().getErrMsg();
        Assertions.assertTrue(errMsg.contains("it does not know restore_local_source,"), errMsg);
        Assertions.assertFalse(errMsg.contains("restore_kept_load"), errMsg);
        Assertions.assertTrue(job.getLocalSourceStagingPartitions().isEmpty());
        Assertions.assertSame(tbl2, db.getTableNullable(CatalogMocker.TEST_TBL2_NAME));
    }

    // what the backends that know the task answer is accepted: the empty snapshot of the tablet loaded at the snapshot
    // and the files of the local snapshot, both with the stats of the local source
    @Test
    public void testSnapshotsOfTheLocalSourceTheBackendsKnowAreAccepted() {
        newHandler();
        RestoreJob job = atomicKeptJob();
        List<SnapshotTask> snapshots = snapshotTasks(submitted);
        Assertions.assertTrue(snapshots.size() > 2);
        // loaded: no file is left in the snapshot
        TFinishTaskRequest loaded = snapshotReport(snapshots.get(0));
        loaded.setSnapshotFiles(Lists.newArrayList());
        TDownloadStats stats = new TDownloadStats();
        stats.setLocalSourceTablets(1);
        stats.setLocalSourceLoadedTablets(1);
        loaded.setDownloadStats(stats);
        Assertions.assertTrue(job.finishTabletSnapshotTask(snapshots.get(0), loaded));
        // the files of the local snapshot, as the backend answers a task that is not kept-load
        TFinishTaskRequest linked = ordinarySnapshotReport(snapshots.get(1));
        TDownloadStats linkedStats = new TDownloadStats();
        linkedStats.setLocalSourceTablets(1);
        linked.setDownloadStats(linkedStats);
        Assertions.assertTrue(job.finishTabletSnapshotTask(snapshots.get(1), linked));
        // the report without the listing: the backend does not list the files of the snapshot it made
        Assertions.assertTrue(job.finishTabletSnapshotTask(snapshots.get(2), snapshotReport(snapshots.get(2))));
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
    }

    // the report of a task of the whole snapshot (not of the local source) lists the files, as it always did
    @Test
    public void testSnapshotOfTheWholeTabletListsItsFiles() {
        Config.enable_restore_atomic_reuse = false;
        newHandler();
        RestoreJob job = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(job, "allReplicasCreated");
        SnapshotTask whole = snapshotTasks(submitted).get(0);
        Assertions.assertFalse(whole.isRestoreLocalSource());
        Assertions.assertTrue(job.finishTabletSnapshotTask(whole, ordinarySnapshotReport(whole)));
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
    }

    // a late report of the job which is not SNAPSHOTING any more is left alone, as the late failure of a task is
    @Test
    public void testAnOrdinarySnapshotAfterTheJobMovedOnIsIgnored() {
        newHandler();
        RestoreJob job = atomicKeptJob();
        SnapshotTask task = snapshotTasks(submitted).get(0);
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOADING);
        Assertions.assertFalse(job.finishTabletSnapshotTask(task, ordinarySnapshotReport(task)));
        Assertions.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
    }

    @Test
    public void testIsLocalSourceSnapshotReport() {
        TFinishTaskRequest report = ok();
        // without the listing, or with an empty one
        Assertions.assertTrue(RestoreJob.isLocalSourceSnapshotReport(report));
        report.setSnapshotFiles(Lists.newArrayList());
        Assertions.assertTrue(RestoreJob.isLocalSourceSnapshotReport(report));
        // the files only: the ordinary snapshot
        report.setSnapshotFiles(Lists.newArrayList("1.hdr"));
        Assertions.assertFalse(RestoreJob.isLocalSourceSnapshotReport(report));
        // stats that have nothing of the local source: the same
        report.setDownloadStats(new TDownloadStats());
        Assertions.assertFalse(RestoreJob.isLocalSourceSnapshotReport(report));
        TDownloadStats none = new TDownloadStats();
        none.setLocalSourceTablets(0);
        report.setDownloadStats(none);
        Assertions.assertFalse(RestoreJob.isLocalSourceSnapshotReport(report));
        // the backend says it is the local source
        TDownloadStats stats = new TDownloadStats();
        stats.setLocalSourceTablets(1);
        report.setDownloadStats(stats);
        Assertions.assertTrue(RestoreJob.isLocalSourceSnapshotReport(report));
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
        Assertions.assertEquals(TK1, PartitionStateToken.effective(p1()));
    }

    @Test
    public void testOtherKeptMoveErrorsCancelAfterTheMaxRetry() {
        newHandler();
        Config.restore_local_source_task_max_retry = 2;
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
    }

    @Test
    public void testAFailureAfterTheJobMovedOnIsIgnored() {
        newHandler();
        RestoreJob job = atomicKeptJob();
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
        Config.restore_local_source_task_max_retry = 1;
        // a whole snapshot of an atomic restore without the reuse
        Config.enable_restore_atomic_reuse = false;
        RestoreJob plain = prepare(newAtomicJob(tokenBackupJobInfo()));
        Deencapsulation.invoke(plain, "allReplicasCreated");
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, plain.getState());
        SnapshotTask whole = snapshotTasks(submitted).get(0);
        Assertions.assertFalse(whole.isRestoreLocalSource());
        failed(whole, 100);
        Assertions.assertFalse(plain.finishTabletSnapshotTask(whole, failure(TStatusCode.INTERNAL_ERROR,
                RestoreJob.RESTORE_NOT_RETRYABLE + " boom")));
        Assertions.assertEquals(RestoreJobState.SNAPSHOTING, plain.getState());
        Assertions.assertEquals(100, whole.getFailedTimes());
    }

    @Test
    public void testTheFailureOfAWholeMoveIsNotConverged() {
        newHandler();
        Config.restore_local_source_task_max_retry = 1;
        // a whole move of a non-atomic restore that keeps p2 and downloads p1
        setToken(p1(), "another-token");
        RestoreJob job = toSnapshoting(localTokenBackupJobInfo());
        Assertions.assertEquals(1, job.getReuseResult().getKeptPartitions());
        DirMoveTask move = toCommitting(job).get(0);
        Assertions.assertFalse(move.isLocalSourceKept());
        failed(move, 100);
        Assertions.assertFalse(job.finishDirMoveTask(move, failure(TStatusCode.INTERNAL_ERROR,
                RestoreJob.RESTORE_NOT_RETRYABLE + " not for this task")));
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
    }

    // ---------------------------------------------------------------------------------------------
    // backup_restore_merge_idle_ticks and backup_restore_run_on_task_finish on a restore kept by the token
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
    public void testMergedTicksGoFromTheSnapshotsToTheMovesInOneRun() {
        newHandler();
        // the switch off: one state per run
        Config.backup_restore_merge_idle_ticks = false;
        RestoreJob job = atomicKeptJob();
        finishSnapshots(job, snapshotTasks(submitted));
        List<RestoreJobState> states = loggedStates();
        job.run();
        Assertions.assertEquals(RestoreJobState.DOWNLOAD, job.getState());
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
        submitted.clear();
        job = atomicKeptJob();
        finishSnapshots(job, snapshotTasks(submitted));
        submitted.clear();
        states = loggedStates();
        job.run();
        Assertions.assertTrue(job.getStatus().ok(), job.getStatus().toString());
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        Assertions.assertEquals(Lists.newArrayList(RestoreJobState.DOWNLOAD, RestoreJobState.COMMIT), states);
        Assertions.assertTrue(submitted.stream().noneMatch(t -> t instanceof DownloadTask));
        Assertions.assertFalse(moveTasks(submitted).isEmpty());
        // waits for the moves
        job.run();
        Assertions.assertEquals(RestoreJobState.COMMITTING, job.getState());
        Assertions.assertEquals(2, states.size());
    }

    // runs everything the nudge thread of the handler has been given so far
    private static void drainNudges(BackupHandler handler) throws Exception {
        ExecutorService executor = Deencapsulation.getField(handler, "nudgeExecutor");
        executor.submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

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
            site.reports.add(job -> Assertions.assertTrue(job.finishTabletSnapshotTask(task, snapshotReport(task))));
        }
        SnapshotTask last = tasks.get(tasks.size() - 1);
        site.duplicateOfLast = job -> Assertions.assertFalse(job.finishTabletSnapshotTask(last, snapshotReport(last)));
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
        TFinishTaskRequest report = ok();
        report.setDownloadedTabletIds(Lists.newArrayList());
        return report;
    }

    // RestoreJob.finishDirMoveTask: a kept restore in COMMITTING
    private NudgeSite dirMoveSite() {
        NudgeSite site = new NudgeSite();
        site.job = atomicKeptJob();
        List<DirMoveTask> moves = toCommitting(site.job);
        Assertions.assertTrue(moves.size() >= 2, moves.toString());
        for (DirMoveTask move : moves) {
            site.reports.add(job -> Assertions.assertTrue(job.finishDirMoveTask(move, ok())));
        }
        DirMoveTask last = moves.get(moves.size() - 1);
        site.duplicateOfLast = job -> Assertions.assertFalse(job.finishDirMoveTask(last, ok()));
        return site;
    }

    // Sends the reports of the site to a job of the real handler. The job is a spy whose run() does nothing, so what
    // the nudge does is counted: handler.nudge() (the call of the site) and job.run() (the nudge let through).
    private void sendReports(NudgeSite site, boolean switchOn) throws Exception {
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
}
