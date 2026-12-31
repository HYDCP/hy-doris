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
import org.apache.doris.backup.BackupJobInfo.BackupIndexInfo;
import org.apache.doris.backup.BackupJobInfo.BackupOlapTableInfo;
import org.apache.doris.backup.BackupJobInfo.BackupPartitionInfo;
import org.apache.doris.backup.BackupJobInfo.BackupTabletInfo;
import org.apache.doris.backup.RestoreJob.RestoreJobState;
import org.apache.doris.catalog.AutoIncrementGenerator;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OdbcCatalogResource;
import org.apache.doris.catalog.OdbcTable;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.View;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.property.storage.BrokerProperties;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.journal.SerializedJournalEntity;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentBoundedBatchTask;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.DirMoveTask;
import org.apache.doris.task.DownloadTask;
import org.apache.doris.task.SnapshotTask;
import org.apache.doris.thrift.TDownloadStats;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTaskType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.zip.Adler32;

public class RestoreJobTest {

    private Database db;
    private BackupJobInfo jobInfo;
    private RestoreJob job;
    private String label = "test_label";

    private AtomicLong id = new AtomicLong(50000);

    private OlapTable expectedRestoreTbl;

    private long repoId = 20000;

    @Mocked
    private Env env;
    @Mocked
    private InternalCatalog catalog;

    private MockBackupHandler backupHandler;

    private MockRepositoryMgr repoMgr;

    public RestoreJobTest() throws UserException {
    }

    // Thread is not mockable in Jmockit, use subclass instead
    private final class MockBackupHandler extends BackupHandler {
        public MockBackupHandler(Env env) {
            super(env);
        }

        // the jobs nudged, whether or not Config.backup_restore_run_on_task_finish lets the nudge through
        private final List<Long> nudgedJobIds = new CopyOnWriteArrayList<>();

        @Override
        public void nudge(long dbId, long jobId) {
            nudgedJobIds.add(jobId);
            super.nudge(dbId, jobId);
        }

        @Override
        public RepositoryMgr getRepoMgr() {
            return repoMgr;
        }
    }

    // Thread is not mockable in Jmockit, use subclass instead
    private final class MockRepositoryMgr extends RepositoryMgr {
        public MockRepositoryMgr() {
            super();
        }

        @Override
        public Repository getRepo(long repoId) {
            return repo;
        }
    }

    @Mocked
    private EditLog editLog;
    @Mocked
    private SystemInfoService systemInfoService;

    @Injectable
    private Repository repo = new Repository(repoId, "repo", false, "bos://my_repo",
            FileSystemFactory.get(BrokerProperties.of("broker", Maps.newHashMap())));

    private BackupMeta backupMeta;

    // a mock, as the cascaded one these cases had before env was recorded partially: no tablet is registered
    @Mocked
    private TabletInvertedIndex invertedIndex;

    // the state of the job at every restore edit log written
    private final List<RestoreJobState> loggedStates = new CopyOnWriteArrayList<>();
    private boolean origMergeIdleTicks;
    private boolean origRunOnTaskFinish;

    @Before
    public void setUp() throws Exception {
        origMergeIdleTicks = Config.backup_restore_merge_idle_ticks;
        origRunOnTaskFinish = Config.backup_restore_run_on_task_finish;
        Config.backup_restore_merge_idle_ticks = false;
        Config.backup_restore_run_on_task_finish = false;
        loggedStates.clear();
        db = CatalogMocker.mockDb();
        backupHandler = new MockBackupHandler(env);
        repoMgr = new MockRepositoryMgr();

        Deencapsulation.setField(env, "backupHandler", backupHandler);
        Deencapsulation.setField(env, "alter", new Alter());
        Deencapsulation.setField(env, "frontends", Maps.newConcurrentMap());

        // partial on env, as in BackupJobTest: what is not recorded (getBackupHandler()) runs the real code, so that
        // the nudge of a job reaches the handler above (Thread is unmockable, it can not be cascaded)
        new Expectations(env) {
            {
                env.getInternalCatalog();
                minTimes = 0;
                result = catalog;

                catalog.getDbNullable(anyLong);
                minTimes = 0;
                result = db;

                // the cancel of a job gets the resource manager by Env.getCurrentEnv()
                Env.getCurrentEnv();
                minTimes = 0;
                result = env;

                Env.getCurrentEnvJournalVersion();
                minTimes = 0;
                result = FeConstants.meta_version;

                // Env.getCurrentInvertedIndex() is getCurrentEnv().getTabletInvertedIndex(): with env partial, the
                // real getter would return the null field of the mocked env
                env.getTabletInvertedIndex();
                minTimes = 0;
                result = invertedIndex;

                env.getNextId();
                minTimes = 0;
                result = id.getAndIncrement();

                env.getEditLog();
                minTimes = 0;
                result = editLog;

                Env.getCurrentSystemInfo();
                minTimes = 0;
                result = systemInfoService;
            }
        };

        new Expectations() {
            {
                systemInfoService.selectBackendIdsForReplicaCreation((ReplicaAllocation) any,
                        Maps.newHashMap(), (TStorageMedium) any, false, true);
                minTimes = 0;
                result = new Delegate() {
                    public synchronized List<Long> selectBackendIdsForReplicaCreation(
                            ReplicaAllocation replicaAlloc, Map<Tag, Integer> nextIndexs,
                            TStorageMedium medium, boolean isStorageMediumSpecified,
                            boolean isOnlyForCheck) {
                        List<Long> beIds = Lists.newArrayList();
                        beIds.add(CatalogMocker.BACKEND1_ID);
                        beIds.add(CatalogMocker.BACKEND2_ID);
                        beIds.add(CatalogMocker.BACKEND3_ID);
                        return beIds;
                    }
                };
            }
        };

        new Expectations() {
            {
                editLog.logBackupJob((BackupJob) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logBackupJob(BackupJob job) {
                        System.out.println("log backup job: " + job);
                    }
                };

                editLog.logRestoreJob((RestoreJob) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJob(RestoreJob job) {
                        loggedStates.add(job.getState());
                    }
                };
            }
        };

        new Expectations() {
            {
                repo.upload(anyString, anyString);
                result = Status.OK;
                minTimes = 0;

                List<BackupMeta> backupMetas = Lists.newArrayList();
                repo.getSnapshotMetaFile(label, backupMetas, -1);
                minTimes = 0;
                result = new Delegate() {
                    public Status getSnapshotMetaFile(String label, List<BackupMeta> backupMetas) {
                        backupMetas.add(backupMeta);
                        return Status.OK;
                    }
                };
            }
        };

        new MockUp<MarkedCountDownLatch>() {
            @Mock
            boolean await(long timeout, TimeUnit unit) {
                return true;
            }
        };

        // gen BackupJobInfo
        jobInfo = new BackupJobInfo();
        jobInfo.backupTime = System.currentTimeMillis();
        jobInfo.dbId = CatalogMocker.TEST_DB_ID;
        jobInfo.dbName = CatalogMocker.TEST_DB_NAME;
        jobInfo.name = label;
        jobInfo.success = true;

        expectedRestoreTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL2_ID);
        BackupOlapTableInfo tblInfo = new BackupOlapTableInfo();
        tblInfo.id = CatalogMocker.TEST_TBL2_ID;
        jobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL2_NAME, tblInfo);

        for (Partition partition : expectedRestoreTbl.getPartitions()) {
            BackupPartitionInfo partInfo = new BackupPartitionInfo();
            partInfo.id = partition.getId();
            tblInfo.partitions.put(partition.getName(), partInfo);

            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE)) {
                BackupIndexInfo idxInfo = new BackupIndexInfo();
                idxInfo.id = index.getId();
                idxInfo.schemaHash = expectedRestoreTbl.getSchemaHashByIndexId(index.getId());
                partInfo.indexes.put(expectedRestoreTbl.getIndexNameById(index.getId()), idxInfo);

                for (Tablet tablet : index.getTablets()) {
                    List<String> files = Lists.newArrayList(tablet.getId() + ".dat",
                            tablet.getId() + ".idx", tablet.getId() + ".hdr");
                    BackupTabletInfo tabletInfo = new BackupTabletInfo(tablet.getId(), files);
                    idxInfo.sortedTabletInfoList.add(tabletInfo);
                }
            }
        }

        // drop this table, cause we want to try restoring this table
        db.unregisterTable(expectedRestoreTbl.getName());

        job = newJob();

        List<Table> tbls = Lists.newArrayList();
        List<Resource> resources = Lists.newArrayList();
        tbls.add(expectedRestoreTbl);
        backupMeta = new BackupMeta(tbls, resources);
    }

    // the repo is set, as by the first run()
    private RestoreJob newJob() {
        RestoreJob restoreJob = new RestoreJob(label, "2018-01-01 01:01:01", db.getId(), db.getFullName(), jobInfo,
                false, new ReplicaAllocation((short) 3), 100000, -1, false, false,
                false, false, false, false, false,
                env, repo.getId());
        Deencapsulation.setField(restoreJob, "repo", repo);
        return restoreJob;
    }

    @After
    public void tearDown() {
        Config.backup_restore_merge_idle_ticks = origMergeIdleTicks;
        Config.backup_restore_run_on_task_finish = origRunOnTaskFinish;
    }

    @Test
    public void testSignature() throws AnalysisException {
        Adler32 sig1 = new Adler32();
        sig1.update("name1".getBytes());
        sig1.update("name2".getBytes());
        System.out.println("sig1: " + Math.abs((int) sig1.getValue()));

        Adler32 sig2 = new Adler32();
        sig2.update("name2".getBytes());
        sig2.update("name1".getBytes());
        System.out.println("sig2: " + Math.abs((int) sig2.getValue()));

        OlapTable tbl = db.getOlapTableOrAnalysisException(CatalogMocker.TEST_TBL_NAME);
        List<String> partNames = Lists.newArrayList(tbl.getPartitionNames());
        System.out.println(partNames);
        System.out.println("tbl signature: " + tbl.getSignature(BackupHandler.SIGNATURE_VERSION, partNames));
        tbl.setName("newName");
        partNames = Lists.newArrayList(tbl.getPartitionNames());
        System.out.println("tbl signature: " + tbl.getSignature(BackupHandler.SIGNATURE_VERSION, partNames));
    }

    @Test
    public void testSerialization() throws IOException, AnalysisException {
        // populate the Guava Table fields with non-trivial content, to cover the
        // streaming Table adapter with real metadata objects (SnapshotInfo values)
        com.google.common.collect.Table<Long, Long, SnapshotInfo> snapshotInfos
                = Deencapsulation.getField(job, "snapshotInfos");
        snapshotInfos.put(10001L, 20001L, new SnapshotInfo(db.getId(), CatalogMocker.TEST_TBL2_ID, 30001L, 40001L,
                10001L, 20001L, 1234, "/path/to/snapshot1", Lists.newArrayList("1.dat", "1.idx", "1.hdr")));
        snapshotInfos.put(10002L, 20001L, new SnapshotInfo(db.getId(), CatalogMocker.TEST_TBL2_ID, 30001L, 40001L,
                10002L, 20001L, 1234, "/path/to/snapshot2", Lists.newArrayList("2.dat")));
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo
                = Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(CatalogMocker.TEST_TBL2_ID, 30001L, 99L);

        // 1. Write objects to file
        final Path path = Files.createTempFile("restoreJob", "tmp");
        DataOutputStream out = new DataOutputStream(Files.newOutputStream(path));

        job.write(out);
        out.flush();
        out.close();

        // 2. Read objects from file
        DataInputStream in = new DataInputStream(Files.newInputStream(path));

        RestoreJob job2 = RestoreJob.read(in);

        Assert.assertEquals(job.getJobId(), job2.getJobId());
        Assert.assertEquals(job.getDbId(), job2.getDbId());
        Assert.assertEquals(job.getCreateTime(), job2.getCreateTime());
        Assert.assertEquals(job.getType(), job2.getType());

        com.google.common.collect.Table<Long, Long, SnapshotInfo> readSnapshotInfos
                = Deencapsulation.getField(job2, "snapshotInfos");
        Assert.assertEquals(2, readSnapshotInfos.size());
        SnapshotInfo info1 = readSnapshotInfos.get(10001L, 20001L);
        Assert.assertEquals(CatalogMocker.TEST_TBL2_ID, info1.getTblId());
        Assert.assertEquals("/path/to/snapshot1", info1.getPath());
        Assert.assertEquals(Lists.newArrayList("1.dat", "1.idx", "1.hdr"), info1.getFiles());
        Assert.assertEquals("2.dat", readSnapshotInfos.get(10002L, 20001L).getFiles().get(0));
        com.google.common.collect.Table<Long, Long, Long> readRestoredVersionInfo
                = Deencapsulation.getField(job2, "restoredVersionInfo");
        Assert.assertEquals(Long.valueOf(99L), readRestoredVersionInfo.get(CatalogMocker.TEST_TBL2_ID, 30001L));

        // 3. delete files
        in.close();
        Files.delete(path);
    }

    @Test
    public void testLateTaskOfDoneJobIsRemoved() {
        DownloadTask downloadTask = new DownloadTask(null, CatalogMocker.BACKEND1_ID, 1001L, job.getJobId(),
                db.getId(), Lists.newArrayList());
        SnapshotTask snapshotTask = new SnapshotTask(null, CatalogMocker.BACKEND1_ID, 1002L, job.getJobId(),
                db.getId(), 0, 0, 0, 0, 0, 0, 1, true);
        DirMoveTask dirMoveTask = new DirMoveTask(null, CatalogMocker.BACKEND1_ID, 1003L, job.getJobId(),
                db.getId(), 0, 0, 0, 0, "", 0, true);

        TFinishTaskRequest cancelled = new TFinishTaskRequest();
        TStatus cancelledStatus = new TStatus(TStatusCode.CANCELLED);
        cancelledStatus.setErrorMsgs(Lists.newArrayList("Cancelled"));
        cancelled.setTaskStatus(cancelledStatus);
        TFinishTaskRequest ok = new TFinishTaskRequest();
        ok.setTaskStatus(new TStatus(TStatusCode.OK));

        // a running job keeps its failed tasks in AgentTaskQueue, so ReportHandler can resend them
        Deencapsulation.setField(job, "state", RestoreJobState.DOWNLOADING);
        Assert.assertFalse(job.finishTabletDownloadTask(downloadTask, cancelled));
        Assert.assertFalse(job.finishTabletSnapshotTask(snapshotTask, cancelled));
        Assert.assertFalse(job.finishDirMoveTask(dirMoveTask, cancelled));

        // a done job removes every late task from AgentTaskQueue, whatever the task status is
        for (RestoreJobState doneState : new RestoreJobState[] {RestoreJobState.CANCELLED, RestoreJobState.FINISHED}) {
            Deencapsulation.setField(job, "state", doneState);
            for (TFinishTaskRequest request : new TFinishTaskRequest[] {cancelled, ok}) {
                Assert.assertTrue(job.finishTabletDownloadTask(downloadTask, request));
                Assert.assertTrue(job.finishTabletSnapshotTask(snapshotTask, request));
                Assert.assertTrue(job.finishDirMoveTask(dirMoveTask, request));
            }
        }
    }

    @Test
    public void testStoppedBatchTaskIsReleased() {
        // a batch task without any task stops as soon as it runs
        AgentBoundedBatchTask stoppedBatchTask = new AgentBoundedBatchTask(10, 1);
        stoppedBatchTask.run();
        AgentBoundedBatchTask runningBatchTask = new AgentBoundedBatchTask(10, 1);
        List<AgentBoundedBatchTask> submittedBatchTasks = Deencapsulation.getField(job, "submittedBatchTasks");
        submittedBatchTasks.add(stoppedBatchTask);
        submittedBatchTasks.add(runningBatchTask);

        // submitting the batch task of the next phase releases the stopped batch task of the previous phase
        AgentBoundedBatchTask nextBatchTask = new AgentBoundedBatchTask(10, 1);
        Deencapsulation.invoke(job, "submitBatchTask", nextBatchTask);
        Assert.assertEquals(Lists.newArrayList(runningBatchTask, nextBatchTask), submittedBatchTasks);

        // the create replica tasks which are not submitted yet
        Map<Long, AgentBoundedBatchTask> batchTaskPerTable = Deencapsulation.getField(job, "batchTaskPerTable");
        batchTaskPerTable.put(CatalogMocker.TEST_TBL2_ID, new AgentBoundedBatchTask(10, 1));

        // cancelling the job still cancels the batch task which is not stopped, and releases all batch tasks
        Assert.assertTrue(job.cancel().ok());
        Assert.assertTrue(Deencapsulation.getField(runningBatchTask, "cancelled"));
        Assert.assertTrue(submittedBatchTasks.isEmpty());
        Assert.assertTrue(batchTaskPerTable.isEmpty());
    }

    @Test
    public void testBatchTaskStoppedAfterNextPhaseIsReleasedByRun() {
        AgentBoundedBatchTask previousBatchTask = new AgentBoundedBatchTask(10, 1);
        AgentBoundedBatchTask currentBatchTask = new AgentBoundedBatchTask(10, 1);
        List<AgentBoundedBatchTask> submittedBatchTasks = Deencapsulation.getField(job, "submittedBatchTasks");
        submittedBatchTasks.add(previousBatchTask);
        submittedBatchTasks.add(currentBatchTask);

        // the job is waiting for the tasks of the current phase, and no batch task will be submitted any more
        Deencapsulation.setField(job, "state", RestoreJobState.SNAPSHOTING);
        Map<Long, Long> unfinishedSignatureToId = Deencapsulation.getField(job, "unfinishedSignatureToId");
        unfinishedSignatureToId.put(1001L, 2001L);
        Deencapsulation.setField(job, "repo", repo);

        job.run();
        Assert.assertEquals(Lists.newArrayList(previousBatchTask, currentBatchTask), submittedBatchTasks);

        // the batch task of the previous phase stops after the job has moved to the current phase,
        // the next run() of the job releases it
        Deencapsulation.setField(previousBatchTask, "stopped", true);
        job.run();
        Assert.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());
        Assert.assertEquals(Lists.newArrayList(currentBatchTask), submittedBatchTasks);

        // cancelling the job still cancels the batch task which is not stopped
        Assert.assertTrue(job.cancel().ok());
        Assert.assertTrue(Deencapsulation.getField(currentBatchTask, "cancelled"));
        Assert.assertFalse(Deencapsulation.getField(previousBatchTask, "cancelled"));
        Assert.assertTrue(submittedBatchTasks.isEmpty());
    }

    @Test
    public void testRejectedBatchTaskIsNotKept() {
        new MockUp<AgentTaskExecutor>() {
            @Mock
            public boolean submit(AgentBatchTask task) {
                // the agent-task-pool is full
                return false;
            }
        };

        // a rejected batch task never runs, so it never stops, and must not be kept by the job
        AgentBoundedBatchTask rejectedBatchTask = new AgentBoundedBatchTask(10, 1);
        Deencapsulation.invoke(job, "submitBatchTask", rejectedBatchTask);
        List<AgentBoundedBatchTask> submittedBatchTasks = Deencapsulation.getField(job, "submittedBatchTasks");
        Assert.assertFalse(rejectedBatchTask.isStopped());
        Assert.assertTrue(submittedBatchTasks.isEmpty());
    }

    @Test
    public void testCancelCreatingJobRemovesCreateReplicaTasks() {
        long backendId = CatalogMocker.BACKEND1_ID;
        // tablet 1: registered, but its RPC failed, so it is never reported
        // tablet 2: not registered yet when the job is cancelled
        // tablet 3: a create replica task of another job
        AgentTask failedTask = new CreateTask(backendId, 1L);
        AgentTask otherJobTask = new CreateTask(backendId, 3L);
        MarkedCountDownLatch<Long, Long> latch = new MarkedCountDownLatch<>(2);
        latch.addMark(backendId, 1L);
        latch.addMark(backendId, 2L);
        try {
            Assert.assertTrue(AgentTaskQueue.addTask(failedTask));
            Assert.assertTrue(AgentTaskQueue.addTask(otherJobTask));
            latch.markedCountDownWithStatus(backendId, 1L, org.apache.doris.common.Status.CANCELLED);

            Deencapsulation.setField(job, "createReplicaTasksLatch", latch);
            Deencapsulation.setField(job, "state", RestoreJobState.CREATING);
            Assert.assertTrue(job.cancel().ok());

            Assert.assertEquals(RestoreJobState.CANCELLED, job.getState());
            Assert.assertFalse(AgentTaskQueue.contains(failedTask));
            Assert.assertTrue(AgentTaskQueue.contains(otherJobTask));
        } finally {
            AgentTaskQueue.removeTask(backendId, TTaskType.CREATE, 1L);
            AgentTaskQueue.removeTask(backendId, TTaskType.CREATE, 3L);
        }
    }

    private static final class CreateTask extends AgentTask {
        CreateTask(long backendId, long tabletId) {
            super(null, backendId, TTaskType.CREATE, CatalogMocker.TEST_DB_ID, 0, 0, 0, tabletId);
        }
    }

    @Test
    public void testResetPartitionVisibleAndNextVersionForRestore() throws Exception {
        long visibleVersion = 1234;
        long remotePartId = 123;
        String partName = "p20240723";
        MaterializedIndex index = new MaterializedIndex();
        Partition remotePart = new Partition(remotePartId, partName, index, new HashDistributionInfo());
        remotePart.setVisibleVersionAndTime(visibleVersion, 0);
        remotePart.setNextVersion(visibleVersion + 10);

        OlapTable localTbl = new OlapTable();
        localTbl.setPartitionInfo(new PartitionInfo(PartitionType.RANGE));
        OlapTable remoteTbl = new OlapTable();
        remoteTbl.addPartition(remotePart);
        remoteTbl.setPartitionInfo(new PartitionInfo(PartitionType.RANGE));

        ReplicaAllocation alloc = new ReplicaAllocation();
        job.resetPartitionForRestore(localTbl, remoteTbl, partName, alloc);

        Partition localPart = remoteTbl.getPartition(partName);
        Assert.assertEquals(localPart.getVisibleVersion(), visibleVersion);
        Assert.assertEquals(localPart.getNextVersion(), visibleVersion + 1);
    }

    @Test
    public void testBackupMetaRetainTablesByNameInBackup() throws Exception {
        OlapTable keptTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        BackupMeta meta = new BackupMeta(Lists.newArrayList(keptTbl, expectedRestoreTbl), Lists.newArrayList());

        // a restored table gets renamed, but stays in the meta under the name it had in the backup
        keptTbl.setName("alias_of_test_tbl");
        meta.retainTables(Sets.newHashSet(CatalogMocker.TEST_TBL_NAME));

        Assert.assertSame(keptTbl, meta.getTable(CatalogMocker.TEST_TBL_NAME));
        Assert.assertSame(keptTbl, meta.getTable(CatalogMocker.TEST_TBL_ID));
        Assert.assertNull(meta.getTable(CatalogMocker.TEST_TBL2_NAME));
        Assert.assertNull(meta.getTable(CatalogMocker.TEST_TBL2_ID));
    }

    // Logs DOWNLOAD journals like the EditLog does, and keeps them: the journal has its place in the log when it is
    // queued, and the job releases its locks there.
    private List<Writable> logDownloadJournals() {
        List<Writable> journals = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJob(Writable journal, Runnable afterQueued) {
                        journals.add(journal);
                        afterQueued.run();
                    }
                };
            }
        };
        return journals;
    }

    // Like logDownloadJournals(), and also serializes each journal after it has been queued, like the flusher, and
    // records whether a session could take the write lock of the restored table while the journal was written.
    private List<Writable> logDownloadJournalsLikeFlusher(List<Boolean> couldWriteLockWhileWritten) {
        List<Writable> journals = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJob(Writable journal, Runnable afterQueued) throws Exception {
                        journals.add(journal);
                        afterQueued.run();
                        readDownloadJournal(journal);
                        couldWriteLockWhileWritten.add(canWriteLock(db, expectedRestoreTbl));
                    }
                };
            }
        };
        return journals;
    }

    // What an FE that replays the journal reads from it.
    private RestoreJob readDownloadJournal(Writable journal) throws IOException {
        DataOutputBuffer buffer = new DataOutputBuffer();
        journal.write(buffer);
        return RestoreJob.read(new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength())));
    }

    // Runs after each serialization of the job, like a statement of another session that commits right then.
    private AtomicInteger afterEachSerialization(Consumer<Integer> statement) {
        AtomicInteger serializedNum = new AtomicInteger();
        new MockUp<AbstractJob>() {
            @Mock
            public void write(Invocation inv, DataOutput out) {
                inv.proceed();
                int num = serializedNum.incrementAndGet();
                Thread session = new Thread(() -> statement.accept(num));
                session.start();
                Uninterruptibles.joinUninterruptibly(session);
            }
        };
        return serializedNum;
    }

    private boolean canWriteLock(Database db, Table table) throws InterruptedException {
        AtomicBoolean locked = new AtomicBoolean(true);
        Thread session = new Thread(() -> {
            if (db.tryWriteLock(10, TimeUnit.MILLISECONDS)) {
                db.writeUnlock();
            } else {
                locked.set(false);
            }
            if (table.tryWriteLock(10, TimeUnit.MILLISECONDS)) {
                table.writeUnlock();
            } else {
                locked.set(false);
            }
        });
        session.start();
        session.join();
        return locked.get();
    }

    @Test
    public void testDownloadJournalKeepsOnlyTablesOfRestoredPartitions() throws Exception {
        // test_tbl exists locally and gets a restored partition, test_tbl2 is restored as a new table
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        OlapTable remoteTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL_ID);
        Partition restoredPart = remoteTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        long restoredPartId = 40100L;
        restoredPart.setIdForRestore(restoredPartId);

        BackupPartitionInfo remotePartInfo = new BackupPartitionInfo();
        remotePartInfo.id = CatalogMocker.TEST_SINGLE_PARTITION_ID;
        BackupOlapTableInfo remoteTblInfo = new BackupOlapTableInfo();
        remoteTblInfo.id = CatalogMocker.TEST_TBL_ID;
        remoteTblInfo.partitions.put(restoredPart.getName(), remotePartInfo);
        jobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, remoteTblInfo);

        Deencapsulation.setField(job, "backupMeta",
                new BackupMeta(Lists.newArrayList(remoteTbl, expectedRestoreTbl), Lists.newArrayList()));
        job.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL_NAME, restoredPart));
        job.restoredTbls.add(expectedRestoreTbl);

        List<Writable> journals = logDownloadJournals();

        // the restored table has been registered on the master since PENDING, but not on an FE that replays
        db.registerTable(expectedRestoreTbl);
        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        db.unregisterTable(expectedRestoreTbl.getName());

        Assert.assertEquals(1, journals.size());
        RestoreJob replayedJob = readDownloadJournal(journals.get(0));

        BackupMeta replayedMeta = Deencapsulation.getField(replayedJob, "backupMeta");
        Assert.assertEquals(Sets.newHashSet(CatalogMocker.TEST_TBL_NAME), replayedMeta.getTables().keySet());
        Assert.assertEquals(1, replayedJob.restoredTbls.size());

        // replaying the journal still finds the remote table of the restored partition
        new Expectations() {
            {
                catalog.getDbOrMetaException(anyLong);
                minTimes = 0;
                result = db;
            }
        };
        replayedJob.setEnv(env);
        replayedJob.replayRun();

        Assert.assertNotNull(localTbl.getPartition(restoredPartId));
        Assert.assertNotNull(db.getTableNullable(CatalogMocker.TEST_TBL2_ID));
    }

    // The restored table test_tbl2 has been registered and its first replica has to be downloaded.
    private void prepareDownloadOfRestoredTable() {
        db.registerTable(expectedRestoreTbl);
        putFileMappingOfFirstReplica(expectedRestoreTbl);
        job.restoredTbls.add(expectedRestoreTbl);
        Deencapsulation.setField(job, "backupMeta", backupMeta);
        Deencapsulation.setField(job, "state", RestoreJob.RestoreJobState.SNAPSHOTING);
    }

    // The first replica of the table has to be downloaded.
    private void putFileMappingOfFirstReplica(OlapTable tbl) {
        Partition part = tbl.getPartitions().iterator().next();
        MaterializedIndex index = part.getBaseIndex();
        Tablet tablet = index.getTablets().get(0);
        long replicaId = tablet.getReplicas().get(0).getId();
        RestoreFileMapping.IdChain catalogIds = new RestoreFileMapping.IdChain(tbl.getId(),
                part.getId(), index.getId(), tablet.getId(), replicaId, -1L);
        RestoreFileMapping.IdChain repoIds = new RestoreFileMapping.IdChain(tbl.getId(),
                part.getId(), index.getId(), tablet.getId(), -1L, -1L);
        job.fileMapping.putMapping(catalogIds, repoIds, true);
    }

    private OdbcTable prepareDownloadOfRestoredOdbcTable() {
        OdbcTable restoredOdbcTable = new OdbcTable();
        Deencapsulation.setField(restoredOdbcTable, "id", 40300L);
        Deencapsulation.setField(restoredOdbcTable, "name", "test_restored_odbc_table");
        db.registerTable(restoredOdbcTable);
        job.restoredTbls.add(restoredOdbcTable);
        return restoredOdbcTable;
    }

    private View prepareDownloadOfRestoredView() {
        View restoredView = new View(40200L, "test_restored_view", Lists.newArrayList());
        restoredView.setComment("before");
        db.registerTable(restoredView);
        job.restoredTbls.add(restoredView);
        return restoredView;
    }

    // The existing table test_tbl has got a restored partition.
    private Partition prepareDownloadOfRestoredPartition() throws Exception {
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        OlapTable remoteTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL_ID);
        Partition restoredPart = remoteTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        restoredPart.setIdForRestore(40100L);
        restoredPart.setName("restored_partition");
        localTbl.addPartition(restoredPart);
        job.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL_NAME, restoredPart));
        Deencapsulation.setField(job, "backupMeta",
                new BackupMeta(Lists.newArrayList(remoteTbl, expectedRestoreTbl), Lists.newArrayList()));
        return restoredPart;
    }

    @Test
    public void testDownloadJournalIsQueuedUnderLocksAndWrittenWithoutThem() {
        prepareDownloadOfRestoredTable();

        // a drop of the restored table needs the db write lock, any other change of it needs its write lock
        List<Boolean> couldWriteLock = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 1;
                result = new Delegate() {
                    public void logRestoreJob(Writable journal, Runnable afterQueued) throws InterruptedException {
                        couldWriteLock.add(canWriteLock(db, expectedRestoreTbl));
                        afterQueued.run();
                        // the journal has its place in the log, and is written without the locks
                        couldWriteLock.add(canWriteLock(db, expectedRestoreTbl));
                    }
                };
            }
        };

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        Assert.assertEquals(Lists.newArrayList(false, true), couldWriteLock);
    }

    @Test
    public void testDownloadJournalIsNotLoggedAfterRestoredTableIsDropped() {
        prepareDownloadOfRestoredTable();
        List<Writable> journals = logDownloadJournals();

        // DROP TABLE FORCE commits while the job is being serialized for the DOWNLOAD journal
        afterEachSerialization(num -> db.unregisterTable(expectedRestoreTbl.getName()));

        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
    }

    @Test
    public void testDownloadJournalIsNotLoggedAfterRestoredViewIsDropped() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        List<Writable> journals = logDownloadJournals();

        // DROP VIEW needs no FORCE, and the view is not in the file mapping
        afterEachSerialization(num -> db.unregisterTable(restoredView.getName()));

        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
    }

    @Test
    public void testDownloadJournalIsNotLoggedAfterTableOfRestoredPartitionIsDropped() throws Exception {
        prepareDownloadOfRestoredTable();
        prepareDownloadOfRestoredPartition();
        List<Writable> journals = logDownloadJournals();

        afterEachSerialization(num -> db.unregisterTable(CatalogMocker.TEST_TBL_NAME));

        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
    }

    @Test
    public void testDownloadJournalLocksTablesOfFileMappingInOrderOfIds() throws Exception {
        // test_tbl2 is restored as a new table. test_tbl, which has a smaller id, gets data restored into a partition
        // it has already, so it is only in fileMapping.
        prepareDownloadOfRestoredTable();
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        Assert.assertTrue(localTbl.getId() < expectedRestoreTbl.getId());
        putFileMappingOfFirstReplica(localTbl);
        List<Writable> journals = logDownloadJournals();

        // A load that commits into both tables write locks them in the order of ids, without a timeout. It has
        // locked test_tbl when the job is going to log the DOWNLOAD journal, and goes on to test_tbl2 once the job
        // waits for test_tbl. That is a deadlock if the job holds test_tbl2 by then.
        AtomicBoolean loadLockedBoth = new AtomicBoolean(false);
        List<Thread> loads = Lists.newArrayList();
        afterEachSerialization(num -> {
            if (num != 1) {
                return;
            }
            CountDownLatch firstTableLocked = new CountDownLatch(1);
            Thread load = new Thread(() -> {
                localTbl.writeLock();
                try {
                    firstTableLocked.countDown();
                    ReentrantReadWriteLock lock = Deencapsulation.getField(localTbl, "rwLock");
                    long deadline = System.currentTimeMillis() + 30000;
                    while (!lock.hasQueuedThreads() && System.currentTimeMillis() < deadline) {
                        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
                    }
                    if (expectedRestoreTbl.tryWriteLock(5, TimeUnit.SECONDS)) {
                        loadLockedBoth.set(true);
                        expectedRestoreTbl.writeUnlock();
                    }
                } finally {
                    localTbl.writeUnlock();
                }
            });
            load.start();
            loads.add(load);
            Uninterruptibles.awaitUninterruptibly(firstTableLocked);
        });

        job.waitingAllSnapshotsFinished();
        loads.get(0).join();
        Assert.assertTrue(loadLockedBoth.get());
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(1, journals.size());
    }

    // A replica list that a session changes, as ReportHandler does under the table write lock, once the
    // serialization of the job has read a replica of it. The serialization then fails like Gson does, with a
    // ConcurrentModificationException of the ArrayList.
    private static class ReplicasChangedWhileWritten extends ArrayList<Replica> {
        private final Runnable change;
        private volatile boolean armed = false;

        ReplicasChangedWhileWritten(List<Replica> replicas, Runnable change) {
            super(replicas);
            this.change = change;
        }

        @Override
        public Iterator<Replica> iterator() {
            Iterator<Replica> iterator = super.iterator();
            return new Iterator<Replica>() {
                @Override
                public boolean hasNext() {
                    return iterator.hasNext();
                }

                @Override
                public Replica next() {
                    Replica replica = iterator.next();
                    if (armed) {
                        armed = false;
                        Thread session = new Thread(change);
                        session.start();
                        Uninterruptibles.joinUninterruptibly(session);
                    }
                    return replica;
                }

                @Override
                public void remove() {
                    iterator.remove();
                }
            };
        }
    }

    @Test
    public void testDownloadJournalIsSerializedAgainIfReplicaIsDeletedWhileSerialized() throws Exception {
        prepareDownloadOfRestoredTable();
        Tablet tablet = expectedRestoreTbl.getPartitions().iterator().next().getBaseIndex().getTablets().get(0);
        int replicaNum = tablet.getReplicas().size();
        // Deleting one of 2 replicas after the first has been read ends the iteration without an exception.
        Assert.assertTrue(replicaNum >= 3);
        long backendId = tablet.getReplicas().get(replicaNum - 1).getBackendIdWithoutException();
        ReplicasChangedWhileWritten replicas = new ReplicasChangedWhileWritten(tablet.getReplicas(), () -> {
            expectedRestoreTbl.writeLock();
            try {
                Assert.assertTrue(tablet.deleteReplicaByBackendId(backendId));
            } finally {
                expectedRestoreTbl.writeUnlock();
            }
        });
        Deencapsulation.setField(tablet, "replicas", replicas);
        List<Writable> journals = logDownloadJournals();

        AtomicInteger serializedNum = new AtomicInteger();
        new MockUp<AbstractJob>() {
            @Mock
            public void write(Invocation inv, DataOutput out) {
                if (serializedNum.incrementAndGet() == 1) {
                    replicas.armed = true;
                }
                inv.proceed();
            }
        };

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(2, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertTrue(journals.get(0) instanceof SerializedJournalEntity);
        OlapTable replayedTbl = (OlapTable) readDownloadJournal(journals.get(0)).restoredTbls.get(0);
        Tablet replayedTablet = replayedTbl.getPartitions().iterator().next().getBaseIndex().getTablets().get(0);
        Assert.assertEquals(replicaNum - 1, replayedTablet.getReplicas().size());
    }

    @Test
    public void testCancelAfterRestoredViewIsDroppedRemovesRestoredOdbcTable() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        OdbcTable restoredOdbcTable = prepareDownloadOfRestoredOdbcTable();
        List<Writable> journals = logDownloadJournals();

        afterEachSerialization(num -> db.unregisterTable(restoredView.getName()));
        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());

        // An FE that replays has not got the DOWNLOAD journal, so the ODBC table has never been in its catalog.
        logCancelledJob();
        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(db.getTableNullable(restoredOdbcTable.getId()));
        Assert.assertNull(db.getTableNullable(restoredOdbcTable.getName()));
    }

    // What Alter.modifyViewDef() does to a view, under the same locks.
    private void alterViewComment(View view, String comment) {
        db.writeLock();
        view.writeLock();
        try {
            view.setComment(comment);
            db.unregisterTable(view.getName());
            db.registerTable(view);
        } finally {
            view.writeUnlock();
            db.writeUnlock();
        }
    }

    @Test
    public void testDownloadJournalCarriesViewAlteredWhileSerialized() throws Exception {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        List<Writable> journals = logDownloadJournals();

        // ALTER VIEW commits right after the job has been serialized for the first time. It changes the same View
        // object, and its journal is skipped by an FE that replays, which does not know the view yet.
        AtomicInteger serializedNum = afterEachSerialization(num -> {
            if (num == 1) {
                alterViewComment(restoredView, "after");
            }
        });

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(2, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertTrue(journals.get(0) instanceof SerializedJournalEntity);

        RestoreJob replayedJob = readDownloadJournal(journals.get(0));
        Table replayedView = replayedJob.restoredTbls.stream()
                .filter(tbl -> tbl.getId() == restoredView.getId()).findFirst().get();
        Assert.assertEquals("after", replayedView.getComment());
    }

    @Test
    public void testDownloadJournalCarriesRestoredTableWrittenWhileSerialized() throws Exception {
        prepareDownloadOfRestoredTable();
        List<Writable> journals = logDownloadJournals();

        // any change of an OLAP table takes its write lock, like this ALTER TABLE MODIFY COMMENT
        AtomicInteger serializedNum = afterEachSerialization(num -> {
            if (num == 1) {
                expectedRestoreTbl.writeLock();
                try {
                    expectedRestoreTbl.setComment("after");
                } finally {
                    expectedRestoreTbl.writeUnlock();
                }
            }
        });

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(2, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertEquals("after", readDownloadJournal(journals.get(0)).restoredTbls.get(0).getComment());
    }

    @Test
    public void testDownloadJournalCarriesTableOfRestoredPartitionWrittenWhileSerialized() throws Exception {
        prepareDownloadOfRestoredTable();
        Partition restoredPart = prepareDownloadOfRestoredPartition();
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        List<Writable> journals = logDownloadJournals();

        // the restored partition is inside a table that is not restored, and is changed under the lock of that table
        AtomicInteger serializedNum = afterEachSerialization(num -> {
            if (num == 1) {
                localTbl.writeLock();
                try {
                    restoredPart.setVisibleVersionAndTime(7L, 0L);
                } finally {
                    localTbl.writeUnlock();
                }
            }
        });

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(2, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertEquals(7L, readDownloadJournal(journals.get(0)).restoredPartitions.get(0).second
                .getVisibleVersion());
    }

    @Test
    public void testDownloadJournalIsLeftToFlusherIfRestoredTableKeepsBeingWritten() throws Exception {
        prepareDownloadOfRestoredTable();
        List<Boolean> couldWriteLockWhileWritten = Lists.newArrayList();
        List<Writable> journals = logDownloadJournalsLikeFlusher(couldWriteLockWhileWritten);

        // like loads into a table restored with allow_load, until the job leaves the journal to the flusher, which
        // serializes it under the read lock of the table
        int preSerializedNum = RestoreJob.MAX_PRE_SERIALIZE_DOWNLOAD_JOURNAL_NUM;
        AtomicInteger serializedNum = afterEachSerialization(num -> {
            if (num <= preSerializedNum) {
                expectedRestoreTbl.writeLock();
                expectedRestoreTbl.writeUnlock();
            }
        });

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        // and once more by the flusher
        Assert.assertEquals(preSerializedNum + 1, serializedNum.get());
        // the job itself is queued, and the flusher serializes it once it has its place in the log, under the locks
        Assert.assertEquals(1, journals.size());
        Assert.assertSame(job, journals.get(0));
        Assert.assertEquals(Lists.newArrayList(false), couldWriteLockWhileWritten);
        Assert.assertTrue(canWriteLock(db, expectedRestoreTbl));
    }

    // Not every logged change of the restored objects takes the write lock of a table, so the job can not prove
    // that a journal it has serialized itself is not outdated.
    private void checkDownloadJournalIsOnlySerializedByFlusher() throws Exception {
        List<Boolean> couldWriteLockWhileWritten = Lists.newArrayList();
        List<Writable> journals = logDownloadJournalsLikeFlusher(couldWriteLockWhileWritten);
        AtomicInteger serializedNum = afterEachSerialization(num -> { });

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        // only by the flusher
        Assert.assertEquals(1, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertSame(job, journals.get(0));
        Assert.assertEquals(Lists.newArrayList(false), couldWriteLockWhileWritten);
        Assert.assertTrue(canWriteLock(db, expectedRestoreTbl));
    }

    @Test
    public void testReplicaIsDeletedAfterDownloadJournalLeftToFlusherIsWritten() throws Exception {
        prepareDownloadOfRestoredTable();
        Deencapsulation.setField(expectedRestoreTbl, "autoIncrementGenerator",
                new AutoIncrementGenerator(db.getId(), expectedRestoreTbl.getId(), 1L, 1L));
        Tablet tablet = expectedRestoreTbl.getPartitions().iterator().next().getBaseIndex().getTablets().get(0);
        int replicaNum = tablet.getReplicas().size();
        // Deleting one of 2 replicas after the first has been read ends the iteration without an exception.
        Assert.assertTrue(replicaNum >= 3);
        long backendId = tablet.getReplicas().get(replicaNum - 1).getBackendIdWithoutException();
        // ReportHandler deleting a replica while the flusher serializes the job, which waits for the write lock
        AtomicBoolean deleted = new AtomicBoolean(false);
        ReplicasChangedWhileWritten replicas = new ReplicasChangedWhileWritten(tablet.getReplicas(), () -> {
            if (expectedRestoreTbl.tryWriteLock(10, TimeUnit.MILLISECONDS)) {
                try {
                    deleted.set(tablet.deleteReplicaByBackendId(backendId));
                } finally {
                    expectedRestoreTbl.writeUnlock();
                }
            }
        });
        Deencapsulation.setField(tablet, "replicas", replicas);
        List<Writable> journals = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 1;
                result = new Delegate() {
                    public void logRestoreJob(Writable journal, Runnable afterQueued) throws Exception {
                        afterQueued.run();
                        replicas.armed = true;
                        journals.add(readDownloadJournal(journal));
                    }
                };
            }
        };

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertFalse(deleted.get());
        OlapTable replayedTbl = (OlapTable) ((RestoreJob) journals.get(0)).restoredTbls.get(0);
        Tablet replayedTablet = replayedTbl.getPartitions().iterator().next().getBaseIndex().getTablets().get(0);
        Assert.assertEquals(replicaNum, replayedTablet.getReplicas().size());
        replicas.change.run();
        Assert.assertTrue(deleted.get());
        Assert.assertEquals(replicaNum - 1, tablet.getReplicas().size());
    }

    @Test
    public void testDownloadJournalWithRestoredResourceIsLeftToFlusher() throws Exception {
        prepareDownloadOfRestoredTable();
        job.restoredResources.add(new OdbcCatalogResource("test_restored_resource"));
        checkDownloadJournalIsOnlySerializedByFlusher();
    }

    @Test
    public void testDownloadJournalWithAutoIncrementTableIsLeftToFlusher() throws Exception {
        prepareDownloadOfRestoredTable();
        Deencapsulation.setField(expectedRestoreTbl, "autoIncrementGenerator",
                new AutoIncrementGenerator(db.getId(), expectedRestoreTbl.getId(), 1L, 1L));
        checkDownloadJournalIsOnlySerializedByFlusher();
    }

    @Test
    public void testDownloadJournalWithStoragePolicyIsLeftToFlusher() throws Exception {
        prepareDownloadOfRestoredTable();
        expectedRestoreTbl.setStoragePolicy("test_storage_policy");
        checkDownloadJournalIsOnlySerializedByFlusher();
    }

    @Test
    public void testDownloadJournalLeftToFlusherIsNotLoggedAfterRestoredViewIsDropped() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        job.restoredResources.add(new OdbcCatalogResource("test_restored_resource"));
        List<Writable> journals = logDownloadJournals();

        db.unregisterTable(restoredView.getName());
        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
    }

    private void logCancelledJob() {
        new Expectations() {
            {
                editLog.logRestoreJob((RestoreJob) any);
                minTimes = 0;
            }
        };
    }

    @Test
    public void testCancelBeforeDownloadJournalRemovesRestoredTableViewAndOdbcTable() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        OdbcTable restoredOdbcTable = prepareDownloadOfRestoredOdbcTable();
        logCancelledJob();

        // no other FE has registered the restored tables
        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(db.getTableNullable(expectedRestoreTbl.getId()));
        Assert.assertNull(db.getTableNullable(restoredView.getId()));
        Assert.assertNull(db.getTableNullable(restoredOdbcTable.getId()));
    }

    @Test
    public void testCancelAfterDownloadJournalKeepsRestoredOdbcTable() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        OdbcTable restoredOdbcTable = prepareDownloadOfRestoredOdbcTable();
        List<Writable> journals = logDownloadJournals();
        logCancelledJob();

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        Assert.assertEquals(1, journals.size());

        // like older FEs that replay the cancellation
        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(db.getTableNullable(expectedRestoreTbl.getId()));
        Assert.assertNull(db.getTableNullable(restoredView.getId()));
        Assert.assertSame(restoredOdbcTable, db.getTableNullable(restoredOdbcTable.getId()));
    }

    // test_tbl exists locally, and the job overwrites its partition, which is tainted if tainted is true
    private Partition prepareDownloadOfOverwrittenPartition(boolean tainted) {
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        Partition localPart = localTbl.getPartitions().iterator().next();
        putFileMappingOfFirstReplica(localTbl);
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo
                = Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(localTbl.getId(), localPart.getId(), localPart.getVisibleVersion());
        if (tainted) {
            PartitionStateToken.taint(localPart);
        }
        return localPart;
    }

    private boolean canWriteLockTable(Table table) throws InterruptedException {
        AtomicBoolean locked = new AtomicBoolean(false);
        Thread session = new Thread(() -> {
            if (table.tryWriteLock(10, TimeUnit.MILLISECONDS)) {
                table.writeUnlock();
                locked.set(true);
            }
        });
        session.start();
        session.join();
        return locked.get();
    }

    @Test
    public void testDownloadJournalKeepsTableWriteLockedFromTaintClearUntilWritten() throws Exception {
        prepareDownloadOfRestoredTable();
        Partition localPart = prepareDownloadOfOverwrittenPartition(true);
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);

        // Like the EditLog: the journal has its place in the log once it is queued, then the flusher serializes it,
        // which is what a follower replays, and writes it. An operation that taints the partition write locks the
        // table and logs under it: it must not be able to log between the clear and the DOWNLOAD journal.
        List<Writable> journals = Lists.newArrayList();
        List<RestoreJob> replayedJobs = Lists.newArrayList();
        List<Boolean> couldWriteLockWhileWritten = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                result = new Delegate() {
                    public void logRestoreJob(Writable journal, Runnable afterQueued) throws Exception {
                        journals.add(journal);
                        afterQueued.run();
                        replayedJobs.add(readDownloadJournal(journal));
                        couldWriteLockWhileWritten.add(canWriteLockTable(localTbl));
                    }
                };
            }
        };

        job.waitingAllSnapshotsFinished();
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
        // a job with a taint to clear leaves its journal to the flusher, so the journal is serialized after the clear
        Assert.assertEquals(1, journals.size());
        Assert.assertSame(job, journals.get(0));
        Assert.assertEquals(Lists.newArrayList(false), couldWriteLockWhileWritten);
        Assert.assertTrue(canWriteLockTable(localTbl));
        Assert.assertFalse(PartitionStateToken.isTainted(localPart));

        RestoreJob replayedJob = replayedJobs.get(0);
        Assert.assertEquals(Sets.newHashSet(localPart.getId()),
                Deencapsulation.getField(replayedJob, "taintClearedPartitionIds"));
        // a follower replays the operation that tainted the partition, then the DOWNLOAD journal
        PartitionStateToken.taint(localPart);
        replayedJob.replayClearTaintOfDownloadedPartitions(db);
        Assert.assertFalse(PartitionStateToken.isTainted(localPart));
    }

    @Test
    public void testSkippedDownloadJournalClearsNoTaint() throws Exception {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        Partition localPart = prepareDownloadOfOverwrittenPartition(true);
        List<Writable> journals = logDownloadJournals();

        db.unregisterTable(restoredView.getName());
        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
        // no FE replays a clear, so the master keeps the taint too
        Assert.assertTrue(PartitionStateToken.isTainted(localPart));
        Set<Long> taintClearedPartitionIds = Deencapsulation.getField(job, "taintClearedPartitionIds");
        Assert.assertTrue(taintClearedPartitionIds.isEmpty());
    }

    @Test
    public void testCancelAfterSkippedDownloadJournalTaintsNoPartition() throws Exception {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        Partition localPart = prepareDownloadOfOverwrittenPartition(false);
        List<Writable> journals = logDownloadJournals();
        logCancelledJob();

        db.unregisterTable(restoredView.getName());
        job.waitingAllSnapshotsFinished();
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());

        // Nothing has been downloaded, and the followers replay the cancel of a job that has not logged DOWNLOAD,
        // which taints nothing: so does the master.
        Assert.assertTrue(job.cancel().ok());
        Assert.assertFalse(PartitionStateToken.isTainted(localPart));
    }

    @Test
    public void testReplayCancelRemovesRestoredTableAndViewAndKeepsOdbcTable() throws Exception {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        OdbcTable restoredOdbcTable = prepareDownloadOfRestoredOdbcTable();

        // an FE that replays has its own copy of the job, whose restored tables are not the objects in its catalog
        Deencapsulation.setField(job, "state", RestoreJob.RestoreJobState.DOWNLOAD);
        RestoreJob replayedJob = readDownloadJournal(job);
        Assert.assertNotSame(expectedRestoreTbl, replayedJob.restoredTbls.get(0));
        replayedJob.setEnv(env);
        replayedJob.replayCancel();

        Assert.assertNull(db.getTableNullable(expectedRestoreTbl.getId()));
        Assert.assertNull(db.getTableNullable(restoredView.getId()));
        Assert.assertSame(restoredOdbcTable, db.getTableNullable(restoredOdbcTable.getId()));
    }

    @Test
    public void testCancelKeepsViewCreatedWithNameOfDroppedRestoredView() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        logCancelledJob();

        // DROP VIEW, then CREATE VIEW with the same name. An FE that replays the cancellation has no restored
        // tables in its job if the DOWNLOAD journal has not been logged, and keeps the new view.
        db.unregisterTable(restoredView.getName());
        View newView = new View(60002L, restoredView.getName(), Lists.newArrayList());
        Assert.assertTrue(db.registerTable(newView));

        Assert.assertTrue(job.cancel().ok());
        Assert.assertSame(newView, db.getTableNullable(restoredView.getName()));
        Assert.assertNull(db.getTableNullable(expectedRestoreTbl.getId()));
    }

    @Test
    public void testCancelKeepsTableCreatedWithNameOfDroppedRestoredTable() throws Exception {
        prepareDownloadOfRestoredTable();
        logCancelledJob();

        // DROP TABLE FORCE, then CREATE TABLE with the same name
        db.unregisterTable(expectedRestoreTbl.getName());
        OlapTable newTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL2_ID);
        Deencapsulation.setField(newTbl, "id", 60001L);
        Assert.assertTrue(db.registerTable(newTbl));

        Assert.assertTrue(job.cancel().ok());
        Assert.assertSame(newTbl, db.getTableNullable(expectedRestoreTbl.getName()));
    }

    @Test
    public void testCancelAfterDownloadJournalRemovesRestoredTableByName() throws Exception {
        prepareDownloadOfRestoredTable();
        logCancelledJob();

        // DROP TABLE FORCE, then CREATE TABLE with the same name, after the DOWNLOAD journal on a legacy job
        // prepared without restoredOlapTables (rot == null). Followers upgraded before the master still remove
        // by name for such legacy jobs so they stay consistent with the older master. Jobs with rot remove by id
        // (see RestoreLineageTest#testCancelOfNewTableAfterDownloadKeepsReplacedTableOnMasterAndReplay).
        Deencapsulation.setField(job, "state", RestoreJob.RestoreJobState.DOWNLOADING);
        db.unregisterTable(expectedRestoreTbl.getName());
        OlapTable newTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL2_ID);
        Deencapsulation.setField(newTbl, "id", 60001L);
        Assert.assertTrue(db.registerTable(newTbl));

        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(db.getTableNullable(expectedRestoreTbl.getName()));
    }

    @Test
    public void testCancelKeepsPartitionOfTableCreatedWithNameOfDroppedTable() throws Exception {
        prepareDownloadOfRestoredTable();
        Partition restoredPart = prepareDownloadOfRestoredPartition();
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        logCancelledJob();

        // DROP TABLE FORCE of the table that has got the restored partition, then CREATE TABLE with the same name
        // and a partition with the name of the restored one
        db.unregisterTable(localTbl.getName());
        OlapTable newTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL_ID);
        Deencapsulation.setField(newTbl, "id", 60001L);
        Partition newPart = newTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        newTbl.renamePartition(newPart.getName(), restoredPart.getName());
        Assert.assertTrue(db.registerTable(newTbl));

        Assert.assertTrue(job.cancel().ok());
        Assert.assertSame(newPart, newTbl.getPartition(restoredPart.getName()));
    }

    @Test
    public void testCancelAfterDownloadJournalRemovesPartitionByName() throws Exception {
        prepareDownloadOfRestoredTable();
        Partition restoredPart = prepareDownloadOfRestoredPartition();
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        logCancelledJob();

        // Legacy job prepared without restoredOlapTables (rot == null): removes partition by name to match older FEs.
        Deencapsulation.setField(job, "state", RestoreJob.RestoreJobState.DOWNLOADING);
        db.unregisterTable(localTbl.getName());
        OlapTable newTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL_ID);
        Deencapsulation.setField(newTbl, "id", 60001L);
        Partition newPart = newTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        newTbl.renamePartition(newPart.getName(), restoredPart.getName());
        Assert.assertTrue(db.registerTable(newTbl));

        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(newTbl.getPartition(restoredPart.getName()));
    }

    // DROP RESOURCE of a restored resource, then CREATE RESOURCE with the same name, before the job is cancelled.
    private OdbcCatalogResource cancelAfterRestoredResourceIsCreatedAgain(RestoreJob.RestoreJobState state)
            throws Exception {
        prepareDownloadOfRestoredTable();
        ResourceMgr resourceMgr = new ResourceMgr();
        new Expectations() {
            {
                Env.getCurrentEnv();
                minTimes = 0;
                result = env;

                env.getResourceMgr();
                minTimes = 0;
                result = resourceMgr;
            }
        };
        OdbcCatalogResource restored = new OdbcCatalogResource("test_restored_resource");
        Assert.assertTrue(resourceMgr.createResource(restored, false));
        job.restoredResources.add(restored);
        logCancelledJob();

        resourceMgr.dropResource(restored);
        OdbcCatalogResource created = new OdbcCatalogResource("test_restored_resource");
        Assert.assertTrue(resourceMgr.createResource(created, false));

        Deencapsulation.setField(job, "state", state);
        Assert.assertTrue(job.cancel().ok());
        return (OdbcCatalogResource) resourceMgr.getResource("test_restored_resource");
    }

    @Test
    public void testCancelBeforeDownloadJournalKeepsResourceCreatedWithSameName() throws Exception {
        Assert.assertNotNull(cancelAfterRestoredResourceIsCreatedAgain(RestoreJob.RestoreJobState.SNAPSHOTING));
    }

    @Test
    public void testCancelAfterDownloadJournalRemovesResourceByName() throws Exception {
        Assert.assertNull(cancelAfterRestoredResourceIsCreatedAgain(RestoreJob.RestoreJobState.DOWNLOADING));
    }

    @Test
    public void testCancelRemovesRestoredPartition() throws Exception {
        prepareDownloadOfRestoredTable();
        Partition restoredPart = prepareDownloadOfRestoredPartition();
        OlapTable localTbl = (OlapTable) db.getTableNullable(CatalogMocker.TEST_TBL_ID);
        logCancelledJob();

        Assert.assertTrue(job.cancel().ok());
        Assert.assertNull(localTbl.getPartition(restoredPart.getId()));
        Assert.assertNotNull(localTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_ID));
    }

    // ---------------------------------------------------------------------------------------------
    // backup_restore_merge_idle_ticks and backup_restore_run_on_task_finish on a restore job
    // ---------------------------------------------------------------------------------------------

    private static TFinishTaskRequest ok() {
        TFinishTaskRequest report = new TFinishTaskRequest();
        report.setTaskStatus(new TStatus(TStatusCode.OK));
        return report;
    }

    private static TFinishTaskRequest downloadReport() {
        TFinishTaskRequest report = ok();
        report.setDownloadedTabletIds(Lists.newArrayList());
        return report;
    }

    // the job in DOWNLOADING with the given download tasks outstanding, of different backends; the job has nothing
    // to move at the commit (no snapshot info)
    private List<DownloadTask> downloading(RestoreJob restoreJob, int taskNum) {
        Deencapsulation.setField(restoreJob, "state", RestoreJobState.DOWNLOADING);
        Map<Long, Long> unfinished = Deencapsulation.getField(restoreJob, "unfinishedSignatureToId");
        List<DownloadTask> tasks = Lists.newArrayList();
        for (int i = 0; i < taskNum; i++) {
            long beId = CatalogMocker.BACKEND1_ID + i;
            DownloadTask task = new DownloadTask(null, beId, 7001 + i, restoreJob.getJobId(), db.getId(),
                    Lists.newArrayList());
            unfinished.put(task.getSignature(), beId);
            tasks.add(task);
        }
        return tasks;
    }

    @Test
    public void testMergedTicksGoFromTheDownloadToTheEndInOneRun() {
        // the switch off: one state per run, as before
        job = newJob();
        downloading(job, 0);
        job.run();
        Assert.assertEquals(RestoreJobState.COMMIT, job.getState());
        job.run();
        Assert.assertEquals(RestoreJobState.COMMITTING, job.getState());
        job.run();
        Assert.assertEquals(RestoreJobState.FINISHED, job.getState());
        List<RestoreJobState> oneByOne = Lists.newArrayList(loggedStates);
        Assert.assertEquals(Lists.newArrayList(RestoreJobState.COMMIT, RestoreJobState.FINISHED), oneByOne);

        // the switch on: the job waits while a download task is outstanding, then goes to the end in one run with
        // the same logs in the same order
        Config.backup_restore_merge_idle_ticks = true;
        loggedStates.clear();
        job = newJob();
        DownloadTask task = downloading(job, 1).get(0);
        job.run();
        Assert.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        Assert.assertTrue(loggedStates.isEmpty());
        Assert.assertTrue(job.finishTabletDownloadTask(task, downloadReport()));
        job.run();
        Assert.assertTrue(job.getStatus().toString(), job.getStatus().ok());
        Assert.assertEquals(RestoreJobState.FINISHED, job.getState());
        Assert.assertEquals(oneByOne, loggedStates);
    }

    // The handler runs the nudged job as in the FE: this FE is a ready master and the job is the current one of its
    // database. env.getBackupHandler() is the handler of setUp (set by reflection, Thread is unmockable).
    private void armNudges(RestoreJob nudged) {
        Deencapsulation.setField(backupHandler, "isInit", true);
        new Expectations() {
            {
                env.isReady();
                minTimes = 0;
                result = true;

                env.isMaster();
                minTimes = 0;
                result = true;
            }
        };
        Deencapsulation.invoke(backupHandler, "addBackupOrRestoreJob", db.getId(), nudged);
        backupHandler.nudgedJobIds.clear();
    }

    // waits until everything the nudge thread has been given so far has run
    private void drainNudges() throws Exception {
        ExecutorService executor = Deencapsulation.getField(backupHandler, "nudgeExecutor");
        executor.submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

    // RestoreJob.finishTabletDownloadTask
    @Test
    public void testNudgeOnTheReportOfTheLastDownloadTask() throws Exception {
        Config.backup_restore_run_on_task_finish = true;
        job = newJob();
        List<DownloadTask> tasks = downloading(job, 2);
        armNudges(job);

        // the other task is still outstanding: no nudge
        Assert.assertTrue(job.finishTabletDownloadTask(tasks.get(0), downloadReport()));
        drainNudges();
        Assert.assertTrue(backupHandler.nudgedJobIds.toString(), backupHandler.nudgedJobIds.isEmpty());
        Assert.assertEquals(RestoreJobState.DOWNLOADING, job.getState());

        // the last task: nudged once, and the nudge runs the job, which moves on without waiting for its round
        Assert.assertTrue(job.finishTabletDownloadTask(tasks.get(1), downloadReport()));
        drainNudges();
        Assert.assertEquals(Lists.newArrayList(job.getJobId()), backupHandler.nudgedJobIds);
        Assert.assertEquals(RestoreJobState.COMMIT, job.getState());

        // a duplicate report: not accepted, no nudge
        Assert.assertFalse(job.finishTabletDownloadTask(tasks.get(1), downloadReport()));
        drainNudges();
        Assert.assertEquals(1, backupHandler.nudgedJobIds.size());
    }

    @Test
    public void testNoNudgedRunOnTheDownloadReportWhenTheSwitchIsOff() throws Exception {
        Config.backup_restore_run_on_task_finish = false;
        job = newJob();
        List<DownloadTask> tasks = downloading(job, 2);
        armNudges(job);
        Assert.assertTrue(job.finishTabletDownloadTask(tasks.get(0), downloadReport()));
        Assert.assertTrue(job.finishTabletDownloadTask(tasks.get(1), downloadReport()));
        drainNudges();
        // the last report asks for the nudge, the handler does not run the job: it waits for its next round
        Assert.assertEquals(Lists.newArrayList(job.getJobId()), backupHandler.nudgedJobIds);
        Assert.assertEquals(RestoreJobState.DOWNLOADING, job.getState());
        job.run();
        Assert.assertEquals(RestoreJobState.COMMIT, job.getState());
    }

    // RestoreJob.finishDirMoveTask
    @Test
    public void testNudgeOnTheReportOfTheLastDirMoveTask() throws Exception {
        Config.backup_restore_run_on_task_finish = true;
        job = newJob();
        Deencapsulation.setField(job, "state", RestoreJobState.COMMITTING);
        Map<Long, Long> unfinished = Deencapsulation.getField(job, "unfinishedSignatureToId");
        List<DirMoveTask> moves = Lists.newArrayList();
        for (int i = 0; i < 2; i++) {
            long tabletId = 8001 + i;
            DirMoveTask move = new DirMoveTask(null, CatalogMocker.BACKEND1_ID, 7101 + i, job.getJobId(), db.getId(),
                    CatalogMocker.TEST_TBL2_ID, 1, 1, tabletId, "/path/to/snapshot", 0, true);
            unfinished.put(move.getSignature(), tabletId);
            moves.add(move);
        }
        armNudges(job);

        Assert.assertTrue(job.finishDirMoveTask(moves.get(0), ok()));
        drainNudges();
        Assert.assertTrue(backupHandler.nudgedJobIds.toString(), backupHandler.nudgedJobIds.isEmpty());
        Assert.assertEquals(RestoreJobState.COMMITTING, job.getState());

        Assert.assertTrue(job.finishDirMoveTask(moves.get(1), ok()));
        drainNudges();
        Assert.assertEquals(Lists.newArrayList(job.getJobId()), backupHandler.nudgedJobIds);
        Assert.assertEquals(RestoreJobState.FINISHED, job.getState());

        // a duplicate report after the job is finished: a late task of a done job, removed from AgentTaskQueue,
        // no nudge
        Assert.assertTrue(job.finishDirMoveTask(moves.get(1), ok()));
        drainNudges();
        Assert.assertEquals(1, backupHandler.nudgedJobIds.size());
    }

    // RestoreJob.finishTabletSnapshotTask: the site asks for the nudge on the last report only (the switch is off,
    // the job is not run by it)
    @Test
    public void testNudgeOnTheReportOfTheLastSnapshotTask() throws Exception {
        job = newJob();
        Deencapsulation.setField(job, "state", RestoreJobState.SNAPSHOTING);
        Map<Long, Long> unfinished = Deencapsulation.getField(job, "unfinishedSignatureToId");
        List<SnapshotTask> tasks = Lists.newArrayList();
        for (int i = 0; i < 2; i++) {
            long tabletId = 8001 + i;
            SnapshotTask task = new SnapshotTask(null, CatalogMocker.BACKEND1_ID, 7201 + i, job.getJobId(),
                    db.getId(), CatalogMocker.TEST_TBL2_ID, 1, 1, tabletId, 1, 0, 1000, true);
            unfinished.put(task.getSignature(), tabletId);
            tasks.add(task);
        }
        armNudges(job);

        TFinishTaskRequest report = ok();
        report.setSnapshotPath("/path/to/snapshot");
        Assert.assertTrue(job.finishTabletSnapshotTask(tasks.get(0), report));
        drainNudges();
        Assert.assertTrue(backupHandler.nudgedJobIds.toString(), backupHandler.nudgedJobIds.isEmpty());

        Assert.assertTrue(job.finishTabletSnapshotTask(tasks.get(1), report));
        drainNudges();
        Assert.assertEquals(Lists.newArrayList(job.getJobId()), backupHandler.nudgedJobIds);
        Assert.assertEquals(RestoreJobState.SNAPSHOTING, job.getState());

        Assert.assertFalse(job.finishTabletSnapshotTask(tasks.get(1), report));
        drainNudges();
        Assert.assertEquals(1, backupHandler.nudgedJobIds.size());
    }

    private static byte[] journalOf(Writable writable) throws IOException {
        DataOutputBuffer buffer = new DataOutputBuffer();
        writable.write(buffer);
        return Arrays.copyOf(buffer.getData(), buffer.getLength());
    }

    private static DataInputStream journalInput(byte[] journal) {
        return new DataInputStream(new ByteArrayInputStream(journal));
    }

    // The json of a job which is not done, as AbstractJob.write puts it into a journal or the image
    private static String jsonOf(AbstractJob restoreJob) throws IOException {
        byte[] journal = journalOf(restoreJob);
        return new String(journal, Integer.BYTES, journal.length - Integer.BYTES, StandardCharsets.UTF_8);
    }

    // What an FE that replays an OP_RESTORE_JOB_STATE journal reads from it.
    private static RestoreJobStateChange readStateChangeJournal(Writable journal) throws IOException {
        DataOutputBuffer buffer = new DataOutputBuffer();
        buffer.writeShort(OperationType.OP_RESTORE_JOB_STATE);
        buffer.write(journalOf(journal));
        JournalEntity entity = new JournalEntity();
        entity.readFields(new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength())));
        Assert.assertEquals(OperationType.OP_RESTORE_JOB_STATE, entity.getOpCode());
        return (RestoreJobStateChange) entity.getData();
    }

    // Logs the DOWNLOAD and COMMIT state change journals like the EditLog does, and keeps them, serialized as the
    // flusher writes them. The DOWNLOAD one has its place in the log when it is queued, where the job releases its
    // locks. No whole job journal is logged for these states.
    private List<byte[]> logStateChangeJournals() {
        List<byte[]> journals = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 0;

                editLog.logRestoreJobStateChange((Writable) any, (Runnable) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJobStateChange(Writable journal, Runnable afterQueued) throws IOException {
                        afterQueued.run();
                        journals.add(journalOf(journal));
                    }
                };

                editLog.logRestoreJobStateChange((RestoreJobStateChange) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJobStateChange(RestoreJobStateChange stateChange) throws IOException {
                        journals.add(journalOf(stateChange));
                    }
                };
            }
        };
        return journals;
    }

    // Like logDownloadJournals(), for the DOWNLOAD state change: keeps the journals as handed to the EditLog.
    private List<Writable> logDownloadStateChanges() {
        List<Writable> journals = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 0;

                editLog.logRestoreJobStateChange((Writable) any, (Runnable) any);
                minTimes = 0;
                result = new Delegate() {
                    public void logRestoreJobStateChange(Writable journal, Runnable afterQueued) {
                        journals.add(journal);
                        afterQueued.run();
                    }
                };
            }
        };
        return journals;
    }

    // Like afterEachSerialization(), for the state change.
    private AtomicInteger afterEachStateChangeSerialization(Consumer<Integer> statement) {
        AtomicInteger serializedNum = new AtomicInteger();
        new MockUp<RestoreJobStateChange>() {
            @Mock
            public void write(Invocation inv, DataOutput out) {
                inv.proceed();
                int num = serializedNum.incrementAndGet();
                Thread session = new Thread(() -> statement.accept(num));
                session.start();
                Uninterruptibles.joinUninterruptibly(session);
            }
        };
        return serializedNum;
    }

    // The catalog of a follower before the restore job: test_tbl exists, test_tbl2 doesn't
    private Database mockFollowerDb() throws Exception {
        Database followerDb = CatalogMocker.mockDb();
        followerDb.unregisterTable(CatalogMocker.TEST_TBL2_NAME);
        new Expectations() {
            {
                catalog.getDbOrMetaException(anyLong);
                minTimes = 0;
                result = followerDb;
            }
        };
        return followerDb;
    }

    // The tablets of test_tbl2 in the job info with a manifest root, a logical digest and a prefix digest each, as a
    // backup with a manifest has them. Returns the ids of the tablets.
    private List<Long> putManifestAndDigestsIntoJobInfo() {
        jobInfo.manifestVersion = BackupJobInfo.MANIFEST_VERSION;
        jobInfo.digestAlgorithm = BackupJobInfo.DIGEST_SHA256;
        List<Long> tabletIds = Lists.newArrayList();
        BackupOlapTableInfo tblInfo = jobInfo.backupOlapTableObjects.get(CatalogMocker.TEST_TBL2_NAME);
        for (BackupPartitionInfo partInfo : tblInfo.partitions.values()) {
            for (BackupIndexInfo idxInfo : partInfo.indexes.values()) {
                idxInfo.manifestRootArray = Lists.newArrayList();
                idxInfo.logicalDigestRootArray = Lists.newArrayList();
                idxInfo.prefixDigestRootArray = Lists.newArrayList();
                idxInfo.logicalDigestSchemaSig = "test_schema_sig";
                idxInfo.logicalDigestAlgo = 1;
                for (BackupTabletInfo tabletInfo : idxInfo.sortedTabletInfoList) {
                    idxInfo.tablets.put(tabletInfo.id, tabletInfo.files);
                    idxInfo.tabletsOrder.add(tabletInfo.id);
                    idxInfo.manifestRootArray.add("manifest_" + tabletInfo.id);
                    idxInfo.logicalDigestRootArray.add("logical_" + tabletInfo.id);
                    idxInfo.prefixDigestRootArray.add("prefix_" + tabletInfo.id);
                    tabletIds.add(tabletInfo.id);
                }
            }
        }
        return tabletIds;
    }

    private static TDownloadStats downloadStats(long localSourceTablets, long downloadedFiles) {
        TDownloadStats stats = new TDownloadStats();
        stats.setLocalSourceTablets(localSourceTablets);
        stats.setDownloadedFiles(downloadedFiles);
        return stats;
    }

    @Test
    public void testStateChangeJournalsReplayToSameJobAsWholeJobJournals() throws Exception {
        // The master. test_tbl exists locally and gets a restored partition, test_tbl2 is restored as a new table.
        OlapTable remoteTbl = (OlapTable) CatalogMocker.mockDb().getTableNullable(CatalogMocker.TEST_TBL_ID);
        Partition restoredPart = remoteTbl.getPartition(CatalogMocker.TEST_SINGLE_PARTITION_NAME);
        long restoredPartId = 40100L;
        restoredPart.setIdForRestore(restoredPartId);

        BackupPartitionInfo remotePartInfo = new BackupPartitionInfo();
        remotePartInfo.id = CatalogMocker.TEST_SINGLE_PARTITION_ID;
        BackupOlapTableInfo remoteTblInfo = new BackupOlapTableInfo();
        remoteTblInfo.id = CatalogMocker.TEST_TBL_ID;
        remoteTblInfo.partitions.put(restoredPart.getName(), remotePartInfo);
        jobInfo.backupOlapTableObjects.put(CatalogMocker.TEST_TBL_NAME, remoteTblInfo);
        List<Long> tabletIds = putManifestAndDigestsIntoJobInfo();
        Assert.assertTrue(tabletIds.size() >= 3);
        Deencapsulation.setField(job, "backupMeta",
                new BackupMeta(Lists.newArrayList(remoteTbl, expectedRestoreTbl), Lists.newArrayList()));

        // 1. The creation journal is the whole job in both formats.
        byte[] creationJournal = journalOf(job);

        // 2. What checkAndPrepareMeta, the reuse decision and the snapshot tasks produce before the DOWNLOAD state.
        Deencapsulation.setField(job, "jobId", 60001L);
        job.metaPreparedTime = 1700000000000L;
        Deencapsulation.setField(job, "keptLoadAtSnapshot", Boolean.FALSE);
        job.restoredPartitions.add(Pair.of(CatalogMocker.TEST_TBL_NAME, restoredPart));
        job.restoredTbls.add(expectedRestoreTbl);
        com.google.common.collect.Table<Long, Long, Long> restoredVersionInfo
                = Deencapsulation.getField(job, "restoredVersionInfo");
        restoredVersionInfo.put(CatalogMocker.TEST_TBL_ID, restoredPartId, 99L);
        for (long tabletId = 10001L; tabletId <= 10003L; tabletId++) {
            for (long beId : Lists.newArrayList(CatalogMocker.BACKEND1_ID, CatalogMocker.BACKEND2_ID)) {
                job.snapshotInfos.put(tabletId, beId, new SnapshotInfo(db.getId(), CatalogMocker.TEST_TBL2_ID,
                        30001L, 40001L, tabletId, beId, 1234, "/path/to/snapshot/" + tabletId,
                        Lists.newArrayList(tabletId + ".dat", tabletId + ".hdr")));
            }
            // the partition and the index of the restored table, which the master checks before the DOWNLOAD journal
            job.fileMapping.putMapping(new RestoreFileMapping.IdChain(CatalogMocker.TEST_TBL2_ID,
                    CatalogMocker.TEST_PARTITION1_ID, CatalogMocker.TEST_TBL2_ID, tabletId, 1L, -1L),
                    new RestoreFileMapping.IdChain(CatalogMocker.TEST_TBL2_ID, 30002L, 40002L, tabletId + 100, 2L,
                            -1L), true);
        }
        Map<Long, String> taskErrMsg = Deencapsulation.getField(job, "taskErrMsg");
        taskErrMsg.put(70001L, "a failed and retried task");
        RestoreReuseShadowStats shadowStats = new RestoreReuseShadowStats();
        shadowStats.add(RestoreReuseShadowStats.L0Verdict.REUSABLE, RestoreReuseShadowStats.Unsupported.NONE, 1024L);
        Deencapsulation.setField(job, "reuseShadowStats", shadowStats);
        RestoreReuseResult reuseResult = new RestoreReuseResult();
        reuseResult.addRejected("test_reason");
        RestoreReuseResult.Decision decision = new RestoreReuseResult.Decision();
        decision.tableId = CatalogMocker.TEST_TBL_ID;
        decision.partitionId = CatalogMocker.TEST_SINGLE_PARTITION_ID;
        decision.tableName = CatalogMocker.TEST_TBL_NAME;
        decision.partitionName = CatalogMocker.TEST_SINGLE_PARTITION_NAME;
        decision.kept = true;
        decision.atomic = true;
        decision.stagingTableId = 40400L;
        decision.stagingPartitionId = 40500L;
        reuseResult.addDecision(decision);
        Deencapsulation.setField(job, "reuseResult", reuseResult);
        // the digests are released once the reuse is decided, by two calls here, each with the tablets to keep
        job.releaseJobInfoDigests(Sets.newHashSet(tabletIds.get(0), tabletIds.get(1)));
        job.releaseJobInfoDigests(Sets.newHashSet(tabletIds.get(1), tabletIds.get(2)));
        job.recordLocalSourceStats(new TFinishTaskRequest().setDownloadStats(downloadStats(2, 0)));

        // 3. The master enters DOWNLOAD and COMMIT. Each time, also take the whole job as OP_RESTORE_JOB writes it.
        List<byte[]> stateChangeJournals = logStateChangeJournals();
        byte[] wholeDownloadJournal;
        byte[] wholeCommitJournal;
        Config.enable_restore_job_state_journal = true;
        // the restored table has been registered on the master since PENDING, but not on an FE that replays
        db.registerTable(expectedRestoreTbl);
        try {
            job.waitingAllSnapshotsFinished();
            Assert.assertTrue(job.getStatus().ok());
            Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, job.getState());
            wholeDownloadJournal = journalOf(job);

            // what the download tasks report
            job.recordDownloadStats(CatalogMocker.BACKEND1_ID,
                    new TFinishTaskRequest().setDownloadStats(downloadStats(0, 3))
                            .setDownloadedTabletIds(Lists.newArrayList(10001L)));
            Deencapsulation.invoke(job, "waitingAllDownloadFinished");
            Assert.assertEquals(RestoreJob.RestoreJobState.COMMIT, job.getState());
            Assert.assertNotNull(job.getManifestCheck());
            wholeCommitJournal = journalOf(job);
        } finally {
            Config.enable_restore_job_state_journal = false;
            db.unregisterTable(expectedRestoreTbl.getName());
        }
        Assert.assertEquals(2, stateChangeJournals.size());
        System.out.println("journal bytes, whole job: creation " + creationJournal.length + ", DOWNLOAD "
                + wholeDownloadJournal.length + ", COMMIT " + wholeCommitJournal.length + "; state change: DOWNLOAD "
                + stateChangeJournals.get(0).length + ", COMMIT " + stateChangeJournals.get(1).length);
        Assert.assertTrue(stateChangeJournals.get(0).length < wholeDownloadJournal.length);
        Assert.assertTrue(stateChangeJournals.get(1).length < wholeCommitJournal.length);

        // 4. Follower A replays the whole job journals.
        Database dbA = mockFollowerDb();
        BackupHandler handlerA = new MockBackupHandler(env);
        List<String> jobJsonsA = Lists.newArrayList();
        for (byte[] journal : Lists.newArrayList(creationJournal, wholeDownloadJournal, wholeCommitJournal)) {
            RestoreJob replayedJob = RestoreJob.read(journalInput(journal));
            replayedJob.setEnv(env);
            handlerA.replayAddJob(replayedJob);
            jobJsonsA.add(jsonOf(handlerA.getJob(db.getId())));
        }
        RestoreJob jobA = (RestoreJob) handlerA.getJob(db.getId());

        // 5. Follower B replays the creation journal and the state change journals.
        Database dbB = mockFollowerDb();
        BackupHandler handlerB = new MockBackupHandler(env);
        List<String> jobJsonsB = Lists.newArrayList();
        RestoreJob jobB = RestoreJob.read(journalInput(creationJournal));
        jobB.setEnv(env);
        handlerB.replayAddJob(jobB);
        jobJsonsB.add(jsonOf(handlerB.getJob(db.getId())));
        for (byte[] journal : stateChangeJournals) {
            handlerB.replayRestoreJobStateChange(readStateChangeJournal(out -> out.write(journal)));
            jobJsonsB.add(jsonOf(handlerB.getJob(db.getId())));
        }

        // 6. Both followers hold the same job after every journal, so they write the same image,
        // and either of them continues the job the same way after becoming the master.
        Assert.assertEquals(jobJsonsA.get(0), jobJsonsB.get(0));
        Assert.assertEquals(jobJsonsA.get(1), jobJsonsB.get(1));
        Assert.assertEquals(jobJsonsA.get(2), jobJsonsB.get(2));
        Assert.assertEquals(Boolean.FALSE, Deencapsulation.getField(jobB, "keptLoadAtSnapshot"));
        Assert.assertTrue(jobJsonsB.get(1).contains("\"st\":\"DOWNLOAD\""));
        Assert.assertTrue(jobJsonsB.get(2).contains("\"st\":\"COMMIT\""));
        // the fields the reuse adds are in the journals, the digests and then the manifest roots are released
        Assert.assertTrue(jobJsonsB.get(1).contains("\"rss\""));
        Assert.assertTrue(jobJsonsB.get(1).contains("\"rru\""));
        Assert.assertTrue(jobJsonsB.get(1).contains("\"dls\""));
        Assert.assertTrue(jobJsonsB.get(0).contains("prefix_" + tabletIds.get(0)));
        Assert.assertFalse(jobJsonsB.get(1).contains("prefix_" + tabletIds.get(0)));
        Assert.assertTrue(jobJsonsB.get(1).contains("logical_" + tabletIds.get(1)));
        Assert.assertFalse(jobJsonsB.get(1).contains("logical_" + tabletIds.get(0)));
        Assert.assertFalse(jobJsonsB.get(1).contains("logical_" + tabletIds.get(2)));
        Assert.assertTrue(jobJsonsB.get(1).contains("manifest_" + tabletIds.get(0)));
        Assert.assertFalse(jobJsonsB.get(2).contains("manifest_" + tabletIds.get(0)));
        Assert.assertTrue(jobJsonsB.get(2).contains("\"mck\""));
        Assert.assertEquals(Sets.newHashSet(40500L), jobB.getLocalSourceStagingPartitions());
        Assert.assertEquals(jobA.getLocalSourceStagingPartitions(), jobB.getLocalSourceStagingPartitions());
        // the backup handler knows the job by its id, which the DOWNLOAD state change sets
        Assert.assertEquals(Sets.newHashSet(60001L), backupHandler.getJobsWithLocalSource());

        // 7. Both followers have the same catalog.
        for (Database followerDb : Lists.newArrayList(dbA, dbB)) {
            OlapTable localTbl = (OlapTable) followerDb.getTableNullable(CatalogMocker.TEST_TBL_ID);
            Assert.assertNotNull(localTbl.getPartition(restoredPartId));
            Assert.assertNotNull(followerDb.getTableNullable(CatalogMocker.TEST_TBL2_ID));
        }

        // 8. The state change journals are applied to the job created by the creation journal, so its
        // restored tables stay the catalog tables, as on the master. A whole job journal replaces the
        // job, so after the COMMIT journal follower A holds a second copy of the tables.
        Assert.assertSame(jobB, handlerB.getJob(db.getId()));
        Assert.assertSame(dbB.getTableNullable(CatalogMocker.TEST_TBL2_ID), jobB.restoredTbls.get(0));
        Assert.assertNotSame(dbA.getTableNullable(CatalogMocker.TEST_TBL2_ID), jobA.restoredTbls.get(0));
    }

    @Test
    public void testCancelAfterDownloadStateChangeKeepsSameNameReplacement() throws Exception {
        byte[] creationJournal = journalOf(job);
        prepareDownloadOfRestoredTable();
        long restoredTableId = expectedRestoreTbl.getId();
        Partition restoredPartition = expectedRestoreTbl.getPartitions().iterator().next();
        RestoreJob.RestoredOlapTable restoredTable = new RestoreJob.RestoredOlapTable(restoredTableId);
        restoredTable.getPartitionIds().put(restoredPartition.getName(), restoredPartition.getId());
        Deencapsulation.setField(job, "restoredOlapTables",
                Collections.singletonMap(expectedRestoreTbl.getName(), restoredTable));
        List<byte[]> journals = logStateChangeJournals();

        boolean previous = Config.enable_restore_job_state_journal;
        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
            Assert.assertTrue(job.getStatus().ok());
        } finally {
            Config.enable_restore_job_state_journal = previous;
        }
        Assert.assertEquals(1, journals.size());
        byte[] wholeDownloadJournal = journalOf(job);

        for (boolean useDelta : new boolean[] {false, true}) {
            Database followerDb = mockFollowerDb();
            BackupHandler handler = new MockBackupHandler(env);
            handler.replayAddJob(RestoreJob.read(journalInput(creationJournal)));
            if (useDelta) {
                handler.replayRestoreJobStateChange(readStateChangeJournal(out -> out.write(journals.get(0))));
            } else {
                handler.replayAddJob(RestoreJob.read(journalInput(wholeDownloadJournal)));
            }
            RestoreJob replayedJob = (RestoreJob) handler.getJob(db.getId());
            Assert.assertEquals(Sets.newHashSet(restoredTableId),
                    Deencapsulation.getField(replayedJob, "loggedRestoredTableIds"));
            Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, replayedJob.getState());

            // Apply the catalog effect of DROP TABLE FORCE and CREATE TABLE after DOWNLOAD.
            followerDb.unregisterTable(expectedRestoreTbl.getName());
            OlapTable replacement = (OlapTable) CatalogMocker.mockDb().getTableNullable(restoredTableId);
            long replacementTableId = restoredTableId + 100000;
            Deencapsulation.setField(replacement, "id", replacementTableId);
            Assert.assertTrue(followerDb.registerTable(replacement));
            new Expectations() {
                {
                    catalog.getDbNullable(anyLong);
                    minTimes = 0;
                    result = followerDb;
                }
            };
            Assert.assertFalse(replayedJob.checkRestoredOlapTables(followerDb).ok());
            // The follower becomes master and cancels the restored job.
            logCancelledJob();
            Assert.assertTrue(replayedJob.cancel().ok());
            Assert.assertSame(replacement, followerDb.getTableNullable(replacementTableId));
        }
    }

    @Test
    public void testStateChangeJournalRequiresJobInPreviousState() throws Exception {
        Deencapsulation.setField(job, "backupMeta",
                new BackupMeta(Lists.newArrayList(expectedRestoreTbl), Lists.newArrayList()));
        byte[] creationJournal = journalOf(job);

        List<byte[]> stateChangeJournals = logStateChangeJournals();
        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
            Assert.assertTrue(job.getStatus().ok());
            Deencapsulation.invoke(job, "waitingAllDownloadFinished");
        } finally {
            Config.enable_restore_job_state_journal = false;
        }
        Assert.assertEquals(2, stateChangeJournals.size());

        // the COMMIT state change can't be applied to a job which has not replayed the DOWNLOAD one
        RestoreJob pendingJob = RestoreJob.read(journalInput(creationJournal));
        pendingJob.setEnv(env);
        RestoreJobStateChange commit = readStateChangeJournal(out -> out.write(stateChangeJournals.get(1)));
        Assert.assertThrows(IllegalStateException.class, () -> pendingJob.replayStateChange(commit));
    }

    // The DOWNLOAD state change is logged the same way as the whole job: see the DOWNLOAD journal cases above.
    @Test
    public void testDownloadStateChangeIsNotLoggedAfterRestoredViewIsDropped() {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        List<Writable> journals = logDownloadStateChanges();

        // DROP VIEW needs no FORCE, and the view is not in the file mapping
        afterEachStateChangeSerialization(num -> db.unregisterTable(restoredView.getName()));

        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
        } finally {
            Config.enable_restore_job_state_journal = false;
        }
        Assert.assertEquals(Status.ErrCode.NOT_FOUND, job.getStatus().getErrCode());
        Assert.assertTrue(journals.isEmpty());
        boolean skipped = Deencapsulation.getField(job, "isDownloadJournalSkipped");
        Assert.assertTrue(skipped);
    }

    @Test
    public void testDownloadStateChangeCarriesViewAlteredWhileSerialized() throws Exception {
        prepareDownloadOfRestoredTable();
        View restoredView = prepareDownloadOfRestoredView();
        List<Writable> journals = logDownloadStateChanges();

        // ALTER VIEW commits right after the state change has been serialized for the first time
        AtomicInteger serializedNum = afterEachStateChangeSerialization(num -> {
            if (num == 1) {
                alterViewComment(restoredView, "after");
            }
        });

        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
        } finally {
            Config.enable_restore_job_state_journal = false;
        }
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertEquals(2, serializedNum.get());
        Assert.assertEquals(1, journals.size());
        Assert.assertTrue(journals.get(0) instanceof SerializedJournalEntity);
        Assert.assertEquals(OperationType.OP_RESTORE_JOB_STATE,
                ((SerializedJournalEntity) journals.get(0)).getOpCode());

        RestoreJobStateChange replayed = readStateChangeJournal(journals.get(0));
        Assert.assertEquals(RestoreJob.RestoreJobState.DOWNLOAD, replayed.getState());
        Table replayedView = replayed.restoredTbls.stream()
                .filter(tbl -> tbl.getId() == restoredView.getId()).findFirst().get();
        Assert.assertEquals("after", replayedView.getComment());
    }

    @Test
    public void testDownloadStateChangeWithRestoredResourceIsLeftToFlusher() throws Exception {
        prepareDownloadOfRestoredTable();
        job.restoredResources.add(new OdbcCatalogResource("test_restored_resource"));

        List<Writable> journals = Lists.newArrayList();
        List<Integer> serializedNumWhenQueued = Lists.newArrayList();
        List<Boolean> couldWriteLockWhileWritten = Lists.newArrayList();
        AtomicInteger serializedNum = afterEachStateChangeSerialization(num -> { });
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 0;

                editLog.logRestoreJobStateChange((Writable) any, (Runnable) any);
                times = 1;
                result = new Delegate() {
                    public void logRestoreJobStateChange(Writable journal, Runnable afterQueued) throws Exception {
                        journals.add(journal);
                        afterQueued.run();
                        serializedNumWhenQueued.add(serializedNum.get());
                        // the flusher
                        readStateChangeJournal(journal);
                        couldWriteLockWhileWritten.add(canWriteLock(db, expectedRestoreTbl));
                    }
                };
            }
        };

        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
        } finally {
            Config.enable_restore_job_state_journal = false;
        }
        Assert.assertTrue(job.getStatus().ok());
        Assert.assertTrue(journals.get(0) instanceof RestoreJobStateChange);
        // only by the flusher, which writes it under the locks
        Assert.assertEquals(Lists.newArrayList(0), serializedNumWhenQueued);
        Assert.assertEquals(1, serializedNum.get());
        Assert.assertEquals(Lists.newArrayList(false), couldWriteLockWhileWritten);
        Assert.assertTrue(canWriteLock(db, expectedRestoreTbl));
    }

    @Test
    public void testDownloadStateChangeCarriesTaintClearedPartitions() throws Exception {
        byte[] creationJournal = journalOf(job);
        prepareDownloadOfRestoredTable();
        Partition localPart = prepareDownloadOfOverwrittenPartition(true);

        List<Writable> journals = Lists.newArrayList();
        List<RestoreJobStateChange> replayed = Lists.newArrayList();
        new Expectations() {
            {
                editLog.logRestoreJob((Writable) any, (Runnable) any);
                times = 0;

                editLog.logRestoreJobStateChange((Writable) any, (Runnable) any);
                times = 1;
                result = new Delegate() {
                    public void logRestoreJobStateChange(Writable journal, Runnable afterQueued) throws Exception {
                        journals.add(journal);
                        afterQueued.run();
                        replayed.add(readStateChangeJournal(journal));
                    }
                };
            }
        };

        Config.enable_restore_job_state_journal = true;
        try {
            job.waitingAllSnapshotsFinished();
        } finally {
            Config.enable_restore_job_state_journal = false;
        }
        Assert.assertTrue(job.getStatus().ok());
        // a job with a taint to clear leaves its journal to the flusher, so the journal is serialized after the clear
        Assert.assertTrue(journals.get(0) instanceof RestoreJobStateChange);
        Assert.assertFalse(PartitionStateToken.isTainted(localPart));
        Assert.assertEquals(Sets.newHashSet(localPart.getId()), replayed.get(0).taintClearedPartitionIds);

        // a follower has replayed the operation that tainted the partition, then replays the DOWNLOAD state change
        Database followerDb = mockFollowerDb();
        Partition followerPart = ((OlapTable) followerDb.getTableNullable(CatalogMocker.TEST_TBL_ID))
                .getPartition(localPart.getId());
        PartitionStateToken.taint(followerPart);
        RestoreJob followerJob = RestoreJob.read(journalInput(creationJournal));
        followerJob.setEnv(env);
        followerJob.replayStateChange(replayed.get(0));
        Assert.assertFalse(PartitionStateToken.isTainted(followerPart));
    }
}
