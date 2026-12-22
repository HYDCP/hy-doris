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

package org.apache.doris.alter;

import org.apache.doris.analysis.AlterClause;
import org.apache.doris.analysis.Analyzer;
import org.apache.doris.analysis.BackupStmt;
import org.apache.doris.analysis.BackupStmt.BackupContent;
import org.apache.doris.analysis.BuildIndexClause;
import org.apache.doris.analysis.CancelAlterTableStmt;
import org.apache.doris.analysis.CreateIndexClause;
import org.apache.doris.analysis.DropIndexClause;
import org.apache.doris.analysis.IndexDef;
import org.apache.doris.analysis.ShowAlterStmt;
import org.apache.doris.analysis.TableName;
import org.apache.doris.backup.BackupJob;
import org.apache.doris.backup.BackupJob.BackupJobState;
import org.apache.doris.backup.BackupJobInfo;
import org.apache.doris.backup.BackupMeta;
import org.apache.doris.backup.RestoreReuseJudge;
import org.apache.doris.backup.SnapshotInfo;
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Partition.PartitionState;
import org.apache.doris.catalog.PartitionStateToken;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.DataOutputBuffer;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.task.AgentTask;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTaskType;
import org.apache.doris.transaction.FakeTransactionIDGenerator;
import org.apache.doris.transaction.GlobalTransactionMgr;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;

public class IndexChangeJobTest {

    private static String fileName = "./IndexChangeJobTest";

    private static FakeEditLog fakeEditLog;
    private static FakeEnv fakeEnv;
    private static FakeTransactionIDGenerator fakeTransactionIDGenerator;
    private static GlobalTransactionMgr masterTransMgr;
    private static GlobalTransactionMgr slaveTransMgr;
    private static Env masterEnv;
    private static Env slaveEnv;

    private static Analyzer analyzer;
    private static ConnectContext ctx;
    private static CancelAlterTableStmt cancelAlterTableStmt;

    @Rule
    public ExpectedException expectedEx = ExpectedException.none();

    @Before
    public void setUp()
            throws InstantiationException, IllegalAccessException, IllegalArgumentException, InvocationTargetException,
            NoSuchMethodException, SecurityException, UserException {
        FakeEnv.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        fakeEditLog = new FakeEditLog();
        fakeEnv = new FakeEnv();
        fakeTransactionIDGenerator = new FakeTransactionIDGenerator();
        masterEnv = CatalogTestUtil.createTestCatalog();
        slaveEnv = CatalogTestUtil.createTestCatalog();
        masterTransMgr = (GlobalTransactionMgr) masterEnv.getGlobalTransactionMgr();
        masterTransMgr.setEditLog(masterEnv.getEditLog());
        slaveTransMgr = (GlobalTransactionMgr) slaveEnv.getGlobalTransactionMgr();
        slaveTransMgr.setEditLog(slaveEnv.getEditLog());
        //analyzer = AccessTestUtil.fetchAdminAnalyzer(false);
        // Initialize ConnectContext
        ctx = new ConnectContext();
        new MockUp<ConnectContext>() {
            @Mock
            public ConnectContext get() {
                return ctx;
            }
        };
        FeConstants.runningUnitTest = true;
        AgentTaskQueue.clearAllTasks();
    }

    @Test
    public void testCreateIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(0, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
    }

    @Test
    public void testBuildIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
    }

    @Test
    public void testDropIndexIndexChange() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());
        Assert.assertEquals(olapTable.getIndexes().size(), 0);
    }

    @Test
    // start a build index job, then normally finish it
    public void testBuildIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    // start a drop index job, then normally finish it
    public void testDropIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testCancelBuildIndexIndexChangeNormal() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // cancel build index job
        cancelAlterTableStmt = new CancelAlterTableStmt(ShowAlterStmt.AlterType.INDEX, tableName);
        cancelAlterTableStmt.analyze(analyzer);
        schemaChangeHandler.cancel(cancelAlterTableStmt);

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(0, tasks.size());
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexIndexChangeWhileTableNotStable() throws  Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        expectedEx.expect(DdlException.class);
        expectedEx.expectMessage("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops");
        schemaChangeHandler.process(alterClauses, db, olapTable);

        olapTable.setState(OlapTableState.NORMAL);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        MaterializedIndex baseIndex = testPartition.getBaseIndex();
        Assert.assertEquals(IndexState.NORMAL, baseIndex.getState());
        Assert.assertEquals(PartitionState.NORMAL, testPartition.getState());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        Tablet baseTablet = baseIndex.getTablets().get(0);
        List<Replica> replicas = baseTablet.getReplicas();
        Replica replica2 = replicas.get(1);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job, set replica2 to clone
        replica2.setState(Replica.ReplicaState.CLONE);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

        // rerun waiting txn job, set replica2 to normal
        replica2.setState(Replica.ReplicaState.NORMAL);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testDropIndexIndexChangeWhileTableNotStable() throws  Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);
        expectedEx.expect(DdlException.class);
        expectedEx.expectMessage("errCode = 2, detailMessage = Table[testTable1]'s state(SCHEMA_CHANGE) is not NORMAL. Do not allow doing ALTER ops");
        schemaChangeHandler.process(alterClauses, db, olapTable);

        olapTable.setState(OlapTableState.NORMAL);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
        dropIndexClause.analyze(analyzer);
        alterClauses.add(dropIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Partition testPartition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        MaterializedIndex baseIndex = testPartition.getBaseIndex();
        Assert.assertEquals(IndexState.NORMAL, baseIndex.getState());
        Assert.assertEquals(PartitionState.NORMAL, testPartition.getState());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        Tablet baseTablet = baseIndex.getTablets().get(0);
        List<Replica> replicas = baseTablet.getReplicas();
        Replica replica2 = replicas.get(1);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job, set replica2 to clone
        replica2.setState(Replica.ReplicaState.CLONE);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());

        // rerun waiting txn job, set replica2 to normal
        replica2.setState(Replica.ReplicaState.NORMAL);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);

        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        // finish alter tasks
        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexFailedWithMinFailedNum() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 0);

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(indexChangejob.invertedIndexBatchTask.getTaskNum(), 3);
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is not OBTAIN_LOCK_FAILED, the job should be failed after
        // MIN_FAILED_NUM = 3 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.IO_ERROR);
        Assert.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MIN_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MIN_FAILED_NUM - 1) {
                Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testBuildIndexFailedWithMaxFailedNum() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        String indexName = "index1";
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(1).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Assert.assertEquals(olapTable.getIndexes().size(), 1);
        Assert.assertEquals(olapTable.getIndexes().get(0).getIndexName(), "index1");
        alterClauses.clear();
        BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
        buildIndexClause.analyze(analyzer);
        alterClauses.add(buildIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.NORMAL, olapTable.getState());

        IndexChangeJob indexChangejob = indexChangeJobMap.values().stream().findAny().get();
        Assert.assertEquals(0, indexChangejob.invertedIndexBatchTask.getTaskNum());

        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangejob.getJobState());
        // run waiting txn job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
        Assert.assertEquals(3, indexChangejob.invertedIndexBatchTask.getTaskNum());
        // run running job
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX);
        Assert.assertEquals(3, tasks.size());

        // if one task failed, the job should be failed
        // if task error is OBTAIN_LOCK_FAILED, the job should be failed after
        // MAX_FAILED_NUM = 10 times
        AgentTask agentTask = tasks.get(0);
        agentTask.setErrorCode(TStatusCode.OBTAIN_LOCK_FAILED);
        Assert.assertEquals(agentTask.getFailedTimes(), 0);
        for (int i = 0; i < IndexChangeJob.MAX_FAILED_NUM; i++) {
            agentTask.failed();
            schemaChangeHandler.runAfterCatalogReady();
            if (i < IndexChangeJob.MAX_FAILED_NUM - 1) {
                Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangejob.getJobState());
            }
        }
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangejob.getJobState());
    }

    @Test
    public void testNgramBfBuildIndex() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index");
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(createIndexClause);

        // Test with enable_add_index_for_new_data = true
        ConnectContext context = ConnectContext.get();
        context.getSessionVariable().setEnableAddIndexForNewData(true);
        schemaChangeHandler.process(alterClauses, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(1, table.getIndexes().size());
        Assert.assertEquals("ngram_bf_index", table.getIndexes().get(0).getIndexName());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());
        Assert.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());

        // Clean up for next test
        table.setIndexes(Lists.newArrayList());
        indexChangeJobMap.clear();
        AgentTaskQueue.clearAllTasks();

        // Test with enable_add_index_for_new_data = false
        context.getSessionVariable().setEnableAddIndexForNewData(false);
        String indexName2 = "ngram_bf_index2";
        IndexDef indexDef2 = new IndexDef(indexName2, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index2");

        createIndexClause = new CreateIndexClause(tableName, indexDef2, false);
        createIndexClause.analyze(analyzer);
        ArrayList<AlterClause> alterClauses2 = new ArrayList<>();
        alterClauses2.add(createIndexClause);
        schemaChangeHandler.process(alterClauses2, db, table);
        indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        List<AgentTask> tasks = AgentTaskQueue.getTask(TTaskType.ALTER);
        Assert.assertEquals(1, tasks.size());
        for (AgentTask agentTask : tasks) {
            agentTask.setFinished(true);
        }

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.FINISHED, jobV2.getJobState());
        Assert.assertEquals(1, table.getIndexes().size());
        Assert.assertEquals("ngram_bf_index2", table.getIndexes().get(0).getIndexName());
    }

    @Test
    public void testCancelNgramBfBuildIndex() throws UserException {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        Database db = new Database(CatalogTestUtil.testDbId1, CatalogTestUtil.testDb1);
        masterEnv.unprotectCreateDb(db);
        CatalogTestUtil.createDupTable(db);
        OlapTable table = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId2);
        String indexName = "ngram_bf_index";
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(table.getBaseSchema().get(3).getName()),
                IndexDef.IndexType.NGRAM_BF,
                Maps.newHashMap(), "ngram bf index");
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                table.getName());
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        alterClauses.add(createIndexClause);

        //cancel test can only with enable_add_index_for_new_data = false
        ctx.getSessionVariable().setEnableAddIndexForNewData(false);
        schemaChangeHandler.process(alterClauses, db, table);
        Map<Long, AlterJobV2> indexChangeJobMap = schemaChangeHandler.getAlterJobsV2();
        Assert.assertEquals(1, indexChangeJobMap.size());
        Assert.assertEquals(OlapTableState.SCHEMA_CHANGE, table.getState());

        SchemaChangeJobV2 jobV2 = (SchemaChangeJobV2) indexChangeJobMap.values().stream()
                .findFirst()
                .orElse(null);
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.WAITING_TXN, jobV2.getJobState());
        Assert.assertEquals(0, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.RUNNING, jobV2.getJobState());
        Assert.assertEquals(1, jobV2.schemaChangeBatchTask.getTaskNum());

        cancelAlterTableStmt = new CancelAlterTableStmt(ShowAlterStmt.AlterType.COLUMN, tableName);
        cancelAlterTableStmt.analyze(analyzer);
        schemaChangeHandler.cancel(cancelAlterTableStmt);

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(AlterJobV2.JobState.CANCELLED, jobV2.getJobState());
    }

    // Gives the partition of the test table a state token on the given catalog and returns the partition.
    private static Partition givePartitionStateToken(Env env) throws UserException {
        Database db = env.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        partition.setStateToken(new PartitionStateToken("aaaa", partition.getVisibleVersion(),
                partition.getVisibleVersionTime()));
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        return partition;
    }

    // Creates an inverted index on the test table of the master and a job of it in WAITING_TXN: a BUILD INDEX job, or
    // a DROP INDEX job that drops the index again.
    private static IndexChangeJob createIndexChangeJob(SchemaChangeHandler schemaChangeHandler, boolean isDrop)
            throws UserException {
        return createIndexChangeJob(schemaChangeHandler, "index1", 1, isDrop);
    }

    // The same, of the index of the given name on the column of the table, which may be the second job of the
    // partition (the jobs of the partition are those that were there before and the one that is created).
    private static IndexChangeJob createIndexChangeJob(SchemaChangeHandler schemaChangeHandler, String indexName,
            int column, boolean isDrop) throws UserException {
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        TableName tableName = new TableName(masterEnv.getInternalCatalog().getName(), db.getName(),
                olapTable.getName());
        IndexDef indexDef = new IndexDef(indexName, false,
                Lists.newArrayList(olapTable.getBaseSchema().get(column).getName()),
                IndexDef.IndexType.INVERTED,
                Maps.newHashMap(), "balabala");
        Set<Long> jobIdsBefore = Sets.newHashSet(schemaChangeHandler.getIndexChangeJobs().keySet());
        ArrayList<AlterClause> alterClauses = new ArrayList<>();
        CreateIndexClause createIndexClause = new CreateIndexClause(tableName, indexDef, false);
        createIndexClause.analyze(analyzer);
        alterClauses.add(createIndexClause);
        schemaChangeHandler.process(alterClauses, db, olapTable);
        alterClauses.clear();
        if (isDrop) {
            DropIndexClause dropIndexClause = new DropIndexClause(indexName, false, tableName, false);
            dropIndexClause.analyze(analyzer);
            alterClauses.add(dropIndexClause);
        } else {
            BuildIndexClause buildIndexClause = new BuildIndexClause(tableName, indexName, null, false);
            buildIndexClause.analyze(analyzer);
            alterClauses.add(buildIndexClause);
        }
        schemaChangeHandler.process(alterClauses, db, olapTable);
        Map<Long, IndexChangeJob> indexChangeJobMap = schemaChangeHandler.getIndexChangeJobs();
        Assert.assertEquals(jobIdsBefore.size() + 1, indexChangeJobMap.size());
        IndexChangeJob indexChangeJob = indexChangeJobMap.values().stream()
                .filter(job -> !jobIdsBefore.contains(job.getJobId())).findAny().get();
        Assert.assertEquals(IndexChangeJob.JobState.WAITING_TXN, indexChangeJob.getJobState());
        return indexChangeJob;
    }

    private static IndexChangeJob createBuildIndexJob(SchemaChangeHandler schemaChangeHandler) throws UserException {
        return createIndexChangeJob(schemaChangeHandler, false);
    }

    // The ids of the inverted index jobs of the partition that are not done, as its state token has them.
    private static Set<Long> pendingJobIds(Partition partition) {
        return Sets.newHashSet(PartitionStateToken.getPendingIndexJobIds(partition));
    }

    // Replays the logged job on the follower catalog, as EditLog does with OP_INVERTED_INDEX_JOB.
    private static void replayOnSlave(String loggedJob) throws Exception {
        FakeEnv.setEnv(slaveEnv);
        slaveEnv.getSchemaChangeHandler().replayIndexChangeJob(
                GsonUtils.GSON.fromJson(loggedJob, IndexChangeJob.class));
        FakeEnv.setEnv(masterEnv);
    }

    // The partition of the test table is the only one that has an inverted index job that is not done.
    private static void assertOnlyThePartitionHasAJobThatIsNotDone(SchemaChangeHandler schemaChangeHandler) {
        Map<Long, Set<Long>> partitionIdsOfTables = schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs();
        Assert.assertEquals(Sets.newHashSet(CatalogTestUtil.testTableId1), partitionIdsOfTables.keySet());
        Assert.assertEquals(Sets.newHashSet(CatalogTestUtil.testPartitionId1),
                partitionIdsOfTables.get(CatalogTestUtil.testTableId1));
    }

    // The tasks of the job change the index files of the replicas in place while the table is NORMAL and the version
    // stays the same. The job neither taints the partition nor invalidates its token when it is created, on the master
    // and in the replay, but its id is pending in the token, which is not effective while it is: the jobs are not in
    // the image of the frontend and the token is. A backup and a restore ask the jobs as well
    // (IndexChangeJob#mayChangeIndexFilesSince).
    private void assertCreatingTheJobMarksThePartition(boolean isDrop) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertTrue(slaveEnv.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertTrue(pendingJobIds(partition).isEmpty());

        IndexChangeJob indexChangeJob = createIndexChangeJob(schemaChangeHandler, isDrop);
        Assert.assertEquals(0, AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX).size());
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        assertOnlyThePartitionHasAJobThatIsNotDone(schemaChangeHandler);

        replayOnSlave(indexChangeJob.toJson());
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        assertOnlyThePartitionHasAJobThatIsNotDone(slaveEnv.getSchemaChangeHandler());
        // the log of the creation is replayed again (the image has the id already): the same job, the same mark
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
    }

    @Test
    public void testBuildIndexJobMarksThePartitionWhenCreated() throws Exception {
        assertCreatingTheJobMarksThePartition(false);
    }

    @Test
    public void testDropIndexJobMarksThePartitionWhenCreated() throws Exception {
        assertCreatingTheJobMarksThePartition(true);
    }

    // The tasks wrote the index files of the partition at its version: the state token no longer names them, and the
    // job is no longer pending in it. The partition is not tainted, so its next write (or a backup) gives it a new
    // token.
    private void assertFinishedJobInvalidatesStateToken(boolean isDrop) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        long version = partition.getVisibleVersion();
        IndexChangeJob indexChangeJob = createIndexChangeJob(schemaChangeHandler, isDrop);
        String createLog = indexChangeJob.toJson();
        Set<Long> pending = Sets.newHashSet(indexChangeJob.getJobId());

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertEquals(pending, pendingJobIds(partition));
        assertOnlyThePartitionHasAJobThatIsNotDone(schemaChangeHandler);
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());
        Assert.assertEquals(version, partition.getVisibleVersion());
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertTrue(partition.getStateToken().isBad());
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());

        replayOnSlave(createLog);
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
        Assert.assertEquals(pending, pendingJobIds(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
        Assert.assertTrue(slavePartition.getStateToken().isBad());
        Assert.assertTrue(pendingJobIds(slavePartition).isEmpty());
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        Assert.assertTrue(slaveEnv.getSchemaChangeHandler().getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
    }

    @Test
    public void testFinishedIndexChangeInvalidatesStateToken() throws Exception {
        assertFinishedJobInvalidatesStateToken(false);
    }

    @Test
    public void testFinishedDropIndexChangeInvalidatesStateToken() throws Exception {
        assertFinishedJobInvalidatesStateToken(true);
    }

    @Test
    // the tasks may have changed the index files of some replicas and the cancel does not undo them
    public void testCancelAfterTasksSentTaintsPartition() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangeJob.getJobState());
        Assert.assertTrue(PartitionStateToken.isTainted(partition));
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertNull(PartitionStateToken.effective(partition));

        replayOnSlave(createLog);
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertTrue(PartitionStateToken.isTainted(slavePartition));
        Assert.assertTrue(pendingJobIds(slavePartition).isEmpty());
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
    }

    @Test
    // whether the tasks were sent is not logged (and a new master sends them again): a cancel while WAITING_TXN
    // taints too, on the master and in the replay
    public void testCancelWhileWaitingTxnTaintsPartition() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));

        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangeJob.getJobState());
        Assert.assertEquals(0, AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX).size());
        Assert.assertTrue(PartitionStateToken.isTainted(partition));
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertNull(PartitionStateToken.effective(partition));

        replayOnSlave(createLog);
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertTrue(PartitionStateToken.isTainted(slavePartition));
        Assert.assertTrue(pendingJobIds(slavePartition).isEmpty());
        Assert.assertNull(PartitionStateToken.effective(slavePartition));
    }

    @Test
    // The table is dropped, and the job is cancelled for that reason: the replay of the cancel finds no table, so no
    // partition to change the token of
    public void testReplayOfTheCancelOfAJobOfADroppedTableChangesNothing() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        String createLog = indexChangeJob.toJson();
        Assert.assertTrue(indexChangeJob.cancel("table dropped"));

        replayOnSlave(createLog);
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
        Database slaveDb = slaveEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable slaveTable = (OlapTable) slaveDb.getTableOrDdlException(CatalogTestUtil.testTableId1);
        slaveDb.unregisterTable(slaveTable.getName());
        replayOnSlave(indexChangeJob.toJson());
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, slaveEnv.getSchemaChangeHandler()
                .getIndexChangeJobs().get(indexChangeJob.getJobId()).getJobState());
        // the partition of the dropped table is not touched
        Assert.assertFalse(PartitionStateToken.isTainted(slavePartition));
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(slavePartition));
    }

    // Waits until the thread is queued for the lock, that is, until it waits for the thread that holds it.
    private static void waitUntilQueued(ReentrantReadWriteLock lock, Thread thread) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30000L;
        while (!lock.hasQueuedThread(thread) && System.currentTimeMillis() < deadline) {
            Thread.sleep(1L);
        }
        Assert.assertTrue("the thread does not wait for the lock", lock.hasQueuedThread(thread));
    }

    // A job ends (it is finished by its run, or cancelled) with the write lock of the table held, which changes the
    // state token of the partition: invalidated by a finish, tainted by a cancel, and the job is no longer pending in
    // it. A writer of the table holds the lock here, so the thread that ends the job waits for it. isDone(),
    // isExpire() and mayChangeIndexFilesSince() take no lock (a backup and a restore call them), so meanwhile the job
    // must not be seen done, and a job that is seen done must have the state token of its partition changed, its end
    // time and, for a cancel, its message, and it is not taken for an old one.
    private void assertJobIsNotDoneBeforeTheStateTokenChanges(boolean finish) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        IndexChangeJob.JobState stateBefore = IndexChangeJob.JobState.WAITING_TXN;
        if (finish) {
            schemaChangeHandler.runAfterCatalogReady();
            stateBefore = IndexChangeJob.JobState.RUNNING;
            Assert.assertEquals(stateBefore, indexChangeJob.getJobState());
            for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
                agentTask.setFinished(true);
            }
        }
        // the token of the partition is changed once, and the job is no longer pending in the token that it changed
        Predicate<Partition> tokenChanged = finish
                ? p -> p.getStateToken().isBad() && !PartitionStateToken.hasPendingIndexJob(p)
                : p -> PartitionStateToken.isTainted(p) && !PartitionStateToken.hasPendingIndexJob(p);
        Assert.assertFalse(tokenChanged.test(partition));
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        ReentrantReadWriteLock tableLock = Deencapsulation.getField(olapTable, "rwLock");

        long deadline = System.currentTimeMillis() + 30000L;
        AtomicBoolean ended = new AtomicBoolean(false);
        AtomicBoolean seenDoneBeforeTheTokenChanged = new AtomicBoolean(false);
        AtomicBoolean seenDoneWithoutItsEndTime = new AtomicBoolean(false);
        AtomicBoolean seenDoneWithoutItsMessage = new AtomicBoolean(false);
        AtomicBoolean seenDoneAndExpired = new AtomicBoolean(false);
        Runnable endTheJob = finish ? indexChangeJob::run : () -> indexChangeJob.cancel("user cancelled");
        Thread ender = new Thread(endTheJob);
        // takes no lock, as a backup does: the state of the job, and then the rest
        Thread observer = new Thread(() -> {
            while (!ended.get() && System.currentTimeMillis() < deadline) {
                if (indexChangeJob.isDone()) {
                    seenDoneBeforeTheTokenChanged.set(!tokenChanged.test(partition));
                    seenDoneWithoutItsEndTime.set(indexChangeJob.getFinishedTimeMs() <= 0L);
                    seenDoneWithoutItsMessage.set(!finish
                            && !"user cancelled".equals(Deencapsulation.getField(indexChangeJob, "errMsg")));
                    seenDoneAndExpired.set(indexChangeJob.isExpire());
                    return;
                }
            }
        });
        ender.setDaemon(true);
        observer.setDaemon(true);
        try {
            olapTable.writeLock();
            try {
                observer.start();
                ender.start();
                waitUntilQueued(tableLock, ender);
                // the job is not ended yet, its tasks may still change the index files
                Assert.assertFalse(indexChangeJob.isDone());
                Assert.assertEquals(stateBefore, indexChangeJob.getJobState());
                Assert.assertEquals(-1L, indexChangeJob.getFinishedTimeMs());
                Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(Long.MAX_VALUE));
                Assert.assertFalse(tokenChanged.test(partition));
            } finally {
                olapTable.writeUnlock();
            }
            ender.join(30000L);
            Assert.assertFalse(ender.isAlive());
        } finally {
            ended.set(true);
        }
        observer.join(30000L);
        Assert.assertFalse(observer.isAlive());
        Assert.assertFalse("a job that is seen done has the state token of its partition changed",
                seenDoneBeforeTheTokenChanged.get());
        Assert.assertFalse("a job that is seen done has its end time", seenDoneWithoutItsEndTime.get());
        Assert.assertFalse("a job that is cancelled and seen done has its message", seenDoneWithoutItsMessage.get());
        Assert.assertFalse("a job that is seen done is not an expired one", seenDoneAndExpired.get());
        Assert.assertEquals(finish ? IndexChangeJob.JobState.FINISHED : IndexChangeJob.JobState.CANCELLED,
                indexChangeJob.getJobState());
        Assert.assertTrue(tokenChanged.test(partition));
        Assert.assertTrue(indexChangeJob.getFinishedTimeMs() > 0L);
        Assert.assertTrue(indexChangeJob.isDone());
    }

    @Test
    public void testACancelWaitingForTheTableLockDoesNotMakeTheJobDoneBeforeItTaintsThePartition() throws Exception {
        assertJobIsNotDoneBeforeTheStateTokenChanges(false);
    }

    @Test
    public void testAFinishWaitingForTheTableLockDoesNotMakeTheJobDoneBeforeItInvalidatesTheToken() throws Exception {
        assertJobIsNotDoneBeforeTheStateTokenChanges(true);
    }

    @Test
    // The table is dropped: there is no partition to taint and no lock to take, the job is marked cancelled at once
    public void testCancelOfAJobOfADroppedTableMarksTheJobCancelled() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
        db.unregisterTable(olapTable.getName());

        long before = System.currentTimeMillis();
        Assert.assertTrue(indexChangeJob.cancel("table dropped"));
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, indexChangeJob.getJobState());
        Assert.assertTrue(indexChangeJob.isDone());
        Assert.assertTrue(indexChangeJob.getFinishedTimeMs() >= before);
        Assert.assertTrue(indexChangeJob.toJson().contains("table dropped"));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        // a job that is cancelled is not cancelled again
        Assert.assertFalse(indexChangeJob.cancel("again"));
        Assert.assertFalse(indexChangeJob.toJson().contains("again"));
    }

    @Test
    // isDone(), isExpire() and mayChangeIndexFilesSince() take no lock, and are called by threads other than the one
    // that writes the state and the end time of the job. A write that is not volatile may not be seen by them, or not
    // in the order it was made. That can not be reproduced on demand, so the declarations are what is checked.
    public void testTheStateAndTheEndTimeOfTheJobAreVolatile() throws Exception {
        for (String name : new String[] {"jobState", "finishedTimeMs"}) {
            Assert.assertTrue(name + " is not volatile",
                    Modifier.isVolatile(IndexChangeJob.class.getDeclaredField(name).getModifiers()));
        }
    }

    @Test
    // What a backup and a restore ask the jobs: the partitions, by table, of the jobs that are not done, or that ended
    // at or after a time (a job that is cancelled is as one that is finished)
    public void testTheJobsTellWhichPartitionsMayHaveChangedIndexFilesSince() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(0L).isEmpty());
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Map<Long, Set<Long>> theTestPartition = Collections.singletonMap(CatalogTestUtil.testTableId1,
                Sets.newHashSet(CatalogTestUtil.testPartitionId1));
        Map<Long, Set<Long>> nothing = Collections.emptyMap();

        // not done: whatever the time is
        Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs());
        Assert.assertEquals(theTestPartition,
                schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(Long.MAX_VALUE));
        Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(Long.MAX_VALUE));

        for (IndexChangeJob.JobState doneState : new IndexChangeJob.JobState[] {
                IndexChangeJob.JobState.FINISHED, IndexChangeJob.JobState.CANCELLED}) {
            indexChangeJob.setFinishedTimeMs(5000L);
            indexChangeJob.setJobState(doneState);
            Assert.assertEquals(nothing, schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs());
            Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(4999L));
            Assert.assertEquals(theTestPartition, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(5000L));
            Assert.assertEquals(nothing, schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(5001L));
            Assert.assertTrue(indexChangeJob.mayChangeIndexFilesSince(5000L));
            Assert.assertFalse(indexChangeJob.mayChangeIndexFilesSince(5001L));
        }
    }

    // The writes that end a job, in the order they are made, with what a thread that takes no lock can see of the job
    // and of the state token of its partition just before each of them (and when the edit log is written). The job
    // ends with the write lock of the table held (a finish by its run, a cancel, and the replay of them): the state
    // token of the partition is changed first, then the message of a cancel and the end time are set, then the state,
    // and the edit log is written last, so a thread that sees the job done sees all of it.
    private static class WriteRecordingIndexChangeJob extends IndexChangeJob {
        private final List<String> writes = new ArrayList<>();
        private Predicate<Partition> tokenChanged;
        private Partition partition;

        private void record(String write) {
            writes.add(write + " | token changed: " + tokenChanged.test(partition) + " | state: " + getJobState()
                    + " | end time set: " + (getFinishedTimeMs() > 0L) + " | message: "
                    + Deencapsulation.getField(this, "errMsg") + " | expired: " + isExpire()
                    + " | may change the files: " + mayChangeIndexFilesSince(Long.MAX_VALUE));
        }

        @Override
        public void setFinishedTimeMs(long finishedTimeMs) {
            record("end time");
            super.setFinishedTimeMs(finishedTimeMs);
        }

        @Override
        public void setJobState(JobState jobState) {
            // the initial state is not a write of the end of the job
            if (this.tokenChanged != null) {
                record(jobState.name());
            }
            super.setJobState(jobState);
        }
    }

    // A job that records the writes that end it, as a copy of the job of the test table (gson reads the fields of the
    // job, which is a part of the catalog of the master and which is not the one of the handler any more).
    private static WriteRecordingIndexChangeJob writeRecordingCopyOf(IndexChangeJob job, Partition partition,
            Predicate<Partition> tokenChanged) {
        WriteRecordingIndexChangeJob copy = GsonUtils.GSON.fromJson(job.toJson(), WriteRecordingIndexChangeJob.class);
        copy.partition = partition;
        copy.tokenChanged = tokenChanged;
        return copy;
    }

    private static final Predicate<Partition> TOKEN_INVALIDATED = p -> p.getStateToken().isBad()
            && !PartitionStateToken.hasPendingIndexJob(p);
    private static final Predicate<Partition> TOKEN_TAINTED = p -> PartitionStateToken.isTainted(p)
            && !PartitionStateToken.hasPendingIndexJob(p);

    @Test
    // The finish by the run of the job: the token, the end time, the state, and the edit log last. At no write is the
    // job done or expired, and the end time is set before the state, so a job that is seen done is not taken for one
    // that ended long ago (isExpire() with no end time).
    public void testTheFinishOfTheJobWritesTheStateLast() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        masterEnv.setEditLog(Mockito.mock(EditLog.class));
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        IndexChangeJob created = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, created.getJobState());
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        WriteRecordingIndexChangeJob job = writeRecordingCopyOf(created, partition, TOKEN_INVALIDATED);
        List<String> atTheEditLog = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            job.record("edit log");
            atTheEditLog.add(job.getJobState().name());
            return null;
        }).when(masterEnv.getEditLog()).logIndexChangeJob(Mockito.any());

        boolean runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            job.run();
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
        }
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, job.getJobState());
        Assert.assertEquals(Lists.newArrayList(
                "end time | token changed: true | state: RUNNING | end time set: false | message:  | expired: false"
                        + " | may change the files: true",
                "FINISHED | token changed: true | state: RUNNING | end time set: true | message:  | expired: false"
                        + " | may change the files: true",
                "edit log | token changed: true | state: FINISHED | end time set: true | message:  | expired: false"
                        + " | may change the files: false"), job.writes);
        Assert.assertEquals(Lists.newArrayList("FINISHED"), atTheEditLog);
    }

    // The cancel of the job, which is the same, with the message of the cancel set before the end time.
    private void assertTheCancelOfTheJobWritesTheStateLast(boolean tableExists) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        masterEnv.setEditLog(Mockito.mock(EditLog.class));
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        IndexChangeJob created = createBuildIndexJob(schemaChangeHandler);
        WriteRecordingIndexChangeJob job = writeRecordingCopyOf(created, partition, TOKEN_TAINTED);
        List<String> atTheEditLog = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            job.record("edit log");
            atTheEditLog.add(job.getJobState().name());
            return null;
        }).when(masterEnv.getEditLog()).logIndexChangeJob(Mockito.any());
        if (!tableExists) {
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            db.unregisterTable(CatalogTestUtil.testTable1);
        }

        boolean runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = false;
        try {
            Assert.assertTrue(job.cancel("user cancelled"));
        } finally {
            FeConstants.runningUnitTest = runningUnitTest;
        }
        Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, job.getJobState());
        // the partition of a table that is dropped is not tainted
        String tainted = tableExists ? "true" : "false";
        Assert.assertEquals(Lists.newArrayList(
                "end time | token changed: " + tainted + " | state: WAITING_TXN | end time set: false"
                        + " | message: user cancelled | expired: false | may change the files: true",
                "CANCELLED | token changed: " + tainted + " | state: WAITING_TXN | end time set: true"
                        + " | message: user cancelled | expired: false | may change the files: true",
                "edit log | token changed: " + tainted + " | state: CANCELLED | end time set: true"
                        + " | message: user cancelled | expired: false | may change the files: false"), job.writes);
        Assert.assertEquals(Lists.newArrayList("CANCELLED"), atTheEditLog);
    }

    @Test
    public void testTheCancelOfTheJobWritesTheStateLast() throws Exception {
        assertTheCancelOfTheJobWritesTheStateLast(true);
    }

    @Test
    public void testTheCancelOfTheJobOfADroppedTableWritesTheStateLast() throws Exception {
        assertTheCancelOfTheJobWritesTheStateLast(false);
    }

    // The replay of the end of a job, as it is on a follower: the same order, the end time and the message are those of
    // the log.
    private void assertTheReplayOfTheEndOfTheJobWritesTheStateLast(boolean finish, boolean tableExists)
            throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        IndexChangeJob created = createBuildIndexJob(schemaChangeHandler);
        String createLog = created.toJson();
        // the log of the end, as the master wrote it
        IndexChangeJob ended = GsonUtils.GSON.fromJson(createLog, IndexChangeJob.class);
        ended.setFinishedTimeMs(5000L);
        Deencapsulation.setField(ended, "errMsg", finish ? "" : "user cancelled");
        ended.setJobState(finish ? IndexChangeJob.JobState.FINISHED : IndexChangeJob.JobState.CANCELLED);

        FakeEnv.setEnv(slaveEnv);
        Partition slavePartition = givePartitionStateToken(slaveEnv);
        // the job as the follower has it after the log of its creation
        WriteRecordingIndexChangeJob job = writeRecordingCopyOf(created, slavePartition,
                finish ? TOKEN_INVALIDATED : TOKEN_TAINTED);
        job.replay(GsonUtils.GSON.fromJson(createLog, IndexChangeJob.class));
        Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(slavePartition));
        job.writes.clear();
        if (!tableExists) {
            Database slaveDb = slaveEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            slaveDb.unregisterTable(CatalogTestUtil.testTable1);
        }

        job.replay(ended);
        Assert.assertEquals(ended.getJobState(), job.getJobState());
        Assert.assertEquals(5000L, job.getFinishedTimeMs());
        String changed = tableExists ? "true" : "false";
        String message = finish ? "" : "user cancelled";
        String stateBefore = IndexChangeJob.JobState.WAITING_TXN.name();
        Assert.assertEquals(Lists.newArrayList(
                "end time | token changed: " + changed + " | state: " + stateBefore + " | end time set: false"
                        + " | message: " + message + " | expired: false | may change the files: true",
                ended.getJobState().name() + " | token changed: " + changed + " | state: " + stateBefore
                        + " | end time set: true | message: " + message + " | expired: false"
                        + " | may change the files: true"), job.writes);
        FakeEnv.setEnv(masterEnv);
    }

    @Test
    public void testTheReplayOfTheFinishOfTheJobWritesTheStateLast() throws Exception {
        assertTheReplayOfTheEndOfTheJobWritesTheStateLast(true, true);
    }

    @Test
    public void testTheReplayOfTheCancelOfTheJobWritesTheStateLast() throws Exception {
        assertTheReplayOfTheEndOfTheJobWritesTheStateLast(false, true);
    }

    @Test
    public void testTheReplayOfTheCancelOfTheJobOfADroppedTableWritesTheStateLast() throws Exception {
        assertTheReplayOfTheEndOfTheJobWritesTheStateLast(false, false);
    }

    // The token that a backup of the test table, created at createTime, records for its partition: the token is copied
    // with the metadata of the table before the snapshots are taken (copied by the backup created, which may be before
    // or after the job is created), and omitted when all the snapshots are taken if an index job of the partition may
    // have changed its index files since the backup was created.
    private static class BackupOfTheTestTable {
        private BackupJobInfo info;
        private BackupJob job;
        private OlapTable olapTable;
        private Partition partition;

        BackupOfTheTestTable(long createTime) throws Exception {
            boolean origTrack = Config.restore_state_token_track;
            Config.restore_state_token_track = true;
            try {
                Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
                olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
                partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
                BackupMeta meta = new BackupMeta(Lists.newArrayList(olapTable), Lists.newArrayList());
                Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
                for (MaterializedIndex index : partition.getMaterializedIndices(
                        MaterializedIndex.IndexExtState.VISIBLE)) {
                    for (Tablet tablet : index.getTablets()) {
                        snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), olapTable.getId(),
                                partition.getId(), index.getId(), tablet.getId(), 1L, 0, "/p",
                                Lists.newArrayList()));
                    }
                }
                info = BackupJobInfo.fromCatalog(createTime, "l", db.getFullName(), db.getId(),
                        BackupContent.ALL, meta, snapshots, Maps.newHashMap());
                job = new BackupJob();
                Deencapsulation.setField(job, "env", masterEnv);
                Deencapsulation.setField(job, "dbId", db.getId());
                Deencapsulation.setField(job, "jobInfo", info);
                Deencapsulation.setField(job, "createTime", createTime);
            } finally {
                Config.restore_state_token_track = origTrack;
            }
        }

        String tokenCopiedWithTheMetadata() {
            return info.getOlapTableInfo(olapTable.getName()).getPartInfo(partition.getName()).stateToken;
        }

        String tokenWhenAllSnapshotsAreTaken() {
            job.omitStateTokenOfTaintedPartitions();
            return tokenCopiedWithTheMetadata();
        }
    }

    // The token that a backup of the test table, created at createTime, records, when the metadata is copied and the
    // snapshots are all taken right away.
    private static String stateTokenRecordedByABackupCreatedAt(long createTime) throws Exception {
        return new BackupOfTheTestTable(createTime).tokenWhenAllSnapshotsAreTaken();
    }

    @Test
    // The tasks of the job are being sent or run, and the backup is created before or after the job: the files change
    // while the snapshots are taken, or have been changed by tasks that are not done
    public void testBackupRecordsNoTokenOfAPartitionWhoseIndexJobIsNotDone() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is created while the snapshots are taken (and the token was copied before): the partition has the
        // id of the job pending in its token, which is looked at as a taint is
        BackupOfTheTestTable backupBeforeTheJob = new BackupOfTheTestTable(System.currentTimeMillis());
        Assert.assertEquals("aaaa", backupBeforeTheJob.tokenCopiedWithTheMetadata());
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(partition));
        Assert.assertNull(backupBeforeTheJob.tokenWhenAllSnapshotsAreTaken());
        // the job is created before the backup: the token of the partition is not copied at all
        Assert.assertNull(new BackupOfTheTestTable(System.currentTimeMillis()).tokenCopiedWithTheMetadata());
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, indexChangeJob.getJobState());
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
        // the job was created before the backup
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis() + 3600 * 1000L));
    }

    @Test
    // The jobs are asked as well as the token: a partition that got a token over the mark (a restore that downloads
    // it adopts the token of its backup, and clears the mark) while the job is not done has the job asked
    public void testBackupAsksTheJobOfAPartitionThatHasNoMarkAnyMore() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        Partition partition = givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Assert.assertEquals(Sets.newHashSet(indexChangeJob.getJobId()), pendingJobIds(partition));
        givePartitionStateToken(masterEnv);
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));
        long createTime = System.currentTimeMillis();
        BackupOfTheTestTable backup = new BackupOfTheTestTable(createTime);
        Assert.assertEquals("aaaa", backup.tokenCopiedWithTheMetadata());
        Assert.assertNull(backup.tokenWhenAllSnapshotsAreTaken());
    }

    @Test
    // A job that ended at or after the creation of the backup: the files may have changed while the snapshots were
    // taken. A job that ended before it: its tasks are done, and the partition got a new token afterwards.
    public void testBackupRecordsTheTokenOfAPartitionWhoseIndexJobEndedBeforeItWasCreated() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
            agentTask.setFinished(true);
        }
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());
        long finishedTime = indexChangeJob.getFinishedTimeMs();
        // the finished job invalidated the token: the partition got a new one after that (a write, or a backup)
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertEquals("aaaa", PartitionStateToken.effective(partition));

        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(finishedTime - 1));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(finishedTime));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(finishedTime + 1));
    }

    @Test
    // Index job finishes normally during SNAPSHOTING (removing pij and invalidating the live partition token without
    // leaving a taint), then the FE checkpoints and restarts during UPLOAD_SNAPSHOT/UPLOADING (losing in-memory
    // indexChangeJobs history). Because waitingAllSnapshotsFinished() invalidates the affected partition's token in
    // backupMeta before logging UPLOAD_SNAPSHOT, the restarted FE must still omit the stale token in SAVE_META.
    public void testBackupOmitsTokenAfterIndexJobFinishesAndFeRestartsDuringUpload() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        boolean origTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
            Partition livePart = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
            givePartitionStateToken(masterEnv);
            Assert.assertEquals("aaaa", PartitionStateToken.effective(livePart));

            // 1. Backup copies table metadata into backupMeta (carrying token "aaaa") and enters SNAPSHOTING.
            long backupCreateTime = System.currentTimeMillis();
            OlapTable copiedTbl = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta backupMeta = new BackupMeta(Lists.newArrayList(copiedTbl), Lists.newArrayList());
            Assert.assertEquals("aaaa",
                    PartitionStateToken.effective(copiedTbl.getPartition(CatalogTestUtil.testPartitionId1)));

            BackupJob job = new BackupJob();
            Deencapsulation.setField(job, "env", masterEnv);
            Deencapsulation.setField(job, "dbId", db.getId());
            Deencapsulation.setField(job, "dbName", db.getFullName());
            Deencapsulation.setField(job, "label", "backup_restart_test");
            Deencapsulation.setField(job, "createTime", backupCreateTime);
            Deencapsulation.setField(job, "state", BackupJobState.SNAPSHOTING);
            Deencapsulation.setField(job, "backupMeta", backupMeta);

            // 2. BUILD INDEX overlaps with SNAPSHOTING and finishes normally: pij is removed, no taint is left.
            IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
            schemaChangeHandler.runAfterCatalogReady();
            for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
                agentTask.setFinished(true);
            }
            schemaChangeHandler.runAfterCatalogReady();
            Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());
            Assert.assertFalse(PartitionStateToken.isTaintedOrHasPendingIndexJob(livePart));

            // 3. Snapshots finish -> waitingAllSnapshotsFinished() invalidates the token in backupMeta before
            // logging UPLOAD_SNAPSHOT.
            new MockUp<EditLog>() {
                @Mock
                public boolean exceedMaxJournalSize(BackupJob backupJob) {
                    return false;
                }

                @Mock
                public void logBackupJob(BackupJob backupJob) {
                }
            };
            Deencapsulation.invoke(job, "waitingAllSnapshotsFinished");
            Assert.assertEquals(BackupJobState.UPLOAD_SNAPSHOT, job.getState());

            // 4. Simulate checkpoint + FE restart during upload: serialize/deserialize BackupJob and clear
            // in-memory indexChangeJobs history (not persisted in FE image).
            DataOutputBuffer out = new DataOutputBuffer();
            job.write(out);
            BackupJob restartedJob;
            try (DataInputStream in = new DataInputStream(
                    new ByteArrayInputStream(out.getData(), 0, out.getLength()))) {
                restartedJob = BackupJob.read(in);
            }
            restartedJob.setEnv(masterEnv);
            schemaChangeHandler.getIndexChangeJobs().clear();
            Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfIndexChangeJobsSince(0L).isEmpty());

            // 5. SAVE_META builds BackupJobInfo from persisted backupMeta and runs omitStateTokenOfTaintedPartitions:
            // final jobInfo must NOT carry the stale token "aaaa".
            BackupMeta persistedMeta = Deencapsulation.getField(restartedJob, "backupMeta");
            Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
            for (MaterializedIndex index : livePart.getMaterializedIndices(
                    MaterializedIndex.IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), olapTable.getId(),
                            livePart.getId(), index.getId(), tablet.getId(), 1L, 0, "/p", Lists.newArrayList()));
                }
            }
            BackupJobInfo jobInfo = BackupJobInfo.fromCatalog(backupCreateTime, "backup_restart_test",
                    db.getFullName(), db.getId(), BackupContent.ALL, persistedMeta, snapshots, Maps.newHashMap());
            Deencapsulation.setField(restartedJob, "jobInfo", jobInfo);
            restartedJob.omitStateTokenOfTaintedPartitions();

            Assert.assertNull(jobInfo.getOlapTableInfo(olapTable.getName())
                    .getPartInfo(livePart.getName()).stateToken);
        } finally {
            Config.restore_state_token_track = origTrack;
        }
    }

    @Test
    // Verify omitStateTokenInBackupMeta() also covers:
    // 1. PARTITION_INIT_VERSION (effective EMPTY token) overlapped with a finished index job -> invalidated so
    //    checkpoint + restart yields null instead of resurrecting EMPTY.
    // 2. Partition tainted during SNAPSHOTING (taintedOrPending branch) -> invalidated in backupMeta.
    // 3. BackupContent.METADATA_ONLY -> skipped without modifying backupMeta.
    public void testOmitStateTokenInBackupMetaCoversInitVersionTaintAndMetadataOnly() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        boolean origTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
            Partition livePart = olapTable.getPartition(CatalogTestUtil.testPartitionId1);

            // 1. PARTITION_INIT_VERSION with no explicit token -> effective token is EMPTY.
            livePart.updateVersionForRestore(Partition.PARTITION_INIT_VERSION);
            livePart.setStateToken(null);
            Assert.assertEquals(PartitionStateToken.EMPTY, PartitionStateToken.effective(livePart));

            long createTime = System.currentTimeMillis();
            OlapTable copiedInit = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta initMeta = new BackupMeta(Lists.newArrayList(copiedInit), Lists.newArrayList());
            BackupJob initJob = new BackupJob();
            Deencapsulation.setField(initJob, "env", masterEnv);
            Deencapsulation.setField(initJob, "dbId", db.getId());
            Deencapsulation.setField(initJob, "createTime", createTime);
            Deencapsulation.setField(initJob, "backupMeta", initMeta);

            // An index job finishes after createTime; omitStateTokenInBackupMeta() must invalidate the EMPTY copy.
            IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
            schemaChangeHandler.runAfterCatalogReady();
            for (AgentTask agentTask : AgentTaskQueue.getTask(TTaskType.ALTER_INVERTED_INDEX)) {
                agentTask.setFinished(true);
            }
            schemaChangeHandler.runAfterCatalogReady();
            Assert.assertEquals(IndexChangeJob.JobState.FINISHED, indexChangeJob.getJobState());

            initJob.omitStateTokenInBackupMeta();
            Assert.assertNull(PartitionStateToken.effective(
                    copiedInit.getPartition(CatalogTestUtil.testPartitionId1)));

            // 2. Partition tainted during SNAPSHOTING (no index job history) -> taintedOrPending invalidates copy.
            schemaChangeHandler.getIndexChangeJobs().clear();
            givePartitionStateToken(masterEnv);
            OlapTable copiedTaint = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta taintMeta = new BackupMeta(Lists.newArrayList(copiedTaint), Lists.newArrayList());
            PartitionStateToken.taint(livePart);
            BackupJob taintJob = new BackupJob();
            Deencapsulation.setField(taintJob, "env", masterEnv);
            Deencapsulation.setField(taintJob, "dbId", db.getId());
            Deencapsulation.setField(taintJob, "createTime", System.currentTimeMillis());
            Deencapsulation.setField(taintJob, "backupMeta", taintMeta);

            taintJob.omitStateTokenInBackupMeta();
            Assert.assertNull(PartitionStateToken.effective(
                    copiedTaint.getPartition(CatalogTestUtil.testPartitionId1)));

            // 3. METADATA_ONLY skips backupMeta mutation.
            givePartitionStateToken(masterEnv);
            OlapTable copiedMetaOnly = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta metaOnly = new BackupMeta(Lists.newArrayList(copiedMetaOnly), Lists.newArrayList());
            PartitionStateToken.taint(livePart);
            BackupJob metaOnlyJob = new BackupJob();
            Deencapsulation.setField(metaOnlyJob, "env", masterEnv);
            Deencapsulation.setField(metaOnlyJob, "dbId", db.getId());
            Deencapsulation.setField(metaOnlyJob, "createTime", System.currentTimeMillis());
            Deencapsulation.setField(metaOnlyJob, "backupMeta", metaOnly);
            Map<String, String> props = Deencapsulation.getField(metaOnlyJob, "properties");
            props.put(BackupStmt.PROP_CONTENT, BackupContent.METADATA_ONLY.name());

            metaOnlyJob.omitStateTokenInBackupMeta();
            Assert.assertEquals("aaaa", PartitionStateToken.effective(
                    copiedMetaOnly.getPartition(CatalogTestUtil.testPartitionId1)));

            // 4. Live partition token invalidated in place at the same visible version (e.g. finished index job
            // already expired from history) -> backupMeta copy is invalidated; normal write advancing version keeps it.
            schemaChangeHandler.getIndexChangeJobs().clear();
            givePartitionStateToken(masterEnv);
            OlapTable copiedSameVer = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta sameVerMeta = new BackupMeta(Lists.newArrayList(copiedSameVer), Lists.newArrayList());
            PartitionStateToken.invalidate(livePart);
            BackupJob sameVerJob = new BackupJob();
            Deencapsulation.setField(sameVerJob, "env", masterEnv);
            Deencapsulation.setField(sameVerJob, "dbId", db.getId());
            Deencapsulation.setField(sameVerJob, "createTime", System.currentTimeMillis());
            Deencapsulation.setField(sameVerJob, "backupMeta", sameVerMeta);
            sameVerJob.omitStateTokenInBackupMeta();
            Assert.assertNull(PartitionStateToken.effective(
                    copiedSameVer.getPartition(CatalogTestUtil.testPartitionId1)));

            givePartitionStateToken(masterEnv);
            OlapTable copiedNextVer = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta nextVerMeta = new BackupMeta(Lists.newArrayList(copiedNextVer), Lists.newArrayList());
            livePart.updateVisibleVersionAndTime(livePart.getVisibleVersion() + 1, System.currentTimeMillis());
            livePart.setStateToken(new PartitionStateToken("bbbb", livePart.getVisibleVersion(),
                    livePart.getVisibleVersionTime()));
            BackupJob nextVerJob = new BackupJob();
            Deencapsulation.setField(nextVerJob, "env", masterEnv);
            Deencapsulation.setField(nextVerJob, "dbId", db.getId());
            Deencapsulation.setField(nextVerJob, "createTime", System.currentTimeMillis());
            Deencapsulation.setField(nextVerJob, "backupMeta", nextVerMeta);
            nextVerJob.omitStateTokenInBackupMeta();
            Assert.assertEquals("aaaa", PartitionStateToken.effective(
                    copiedNextVer.getPartition(CatalogTestUtil.testPartitionId1)));
        } finally {
            Config.restore_state_token_track = origTrack;
        }
    }

    @Test
    public void testExpiredIndexJobHistoryWithVersionAdvanceOmitsBackupStateTokens() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        boolean origTrack = Config.restore_state_token_track;
        int origKeep = Config.history_job_keep_max_second;
        Config.restore_state_token_track = true;
        Config.history_job_keep_max_second = 60;
        try {
            SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
            schemaChangeHandler.getIndexChangeJobs().clear();
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            OlapTable olapTable = (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
            Partition livePart = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
            givePartitionStateToken(masterEnv);

            // T1: backup copies metadata at current version with token "aaaa", created 120s ago (> 60s history window).
            Map<Long, SnapshotInfo> snapshots = Maps.newHashMap();
            for (MaterializedIndex index : livePart.getMaterializedIndices(
                    MaterializedIndex.IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    snapshots.put(tablet.getId(), new SnapshotInfo(db.getId(), olapTable.getId(),
                            livePart.getId(), index.getId(), tablet.getId(), 1L, 0, "/p", Lists.newArrayList()));
                }
            }
            OlapTable copiedExpired = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta expiredMeta = new BackupMeta(Lists.newArrayList(copiedExpired), Lists.newArrayList());
            BackupJobInfo expiredInfo = BackupJobInfo.fromCatalog(1L, "l_exp", db.getFullName(), db.getId(),
                    BackupContent.ALL, expiredMeta, snapshots, Maps.newHashMap());
            Assert.assertEquals("aaaa", expiredInfo.getOlapTableInfo(olapTable.getName())
                    .getPartInfo(livePart.getName()).stateToken);

            // T2-T4: an index job finished, a normal write advanced visibleVersion with a new token "bbbb", and the
            // index job history expired and was purged from SchemaChangeHandler.
            livePart.updateVisibleVersionAndTime(livePart.getVisibleVersion() + 1, System.currentTimeMillis());
            livePart.setStateToken(new PartitionStateToken("bbbb", livePart.getVisibleVersion(),
                    livePart.getVisibleVersionTime()));

            long expiredCreateTime = System.currentTimeMillis() - 120_000L;
            BackupJob expiredJob = new BackupJob();
            Deencapsulation.setField(expiredJob, "env", masterEnv);
            Deencapsulation.setField(expiredJob, "dbId", db.getId());
            Deencapsulation.setField(expiredJob, "createTime", expiredCreateTime);
            Deencapsulation.setField(expiredJob, "backupMeta", expiredMeta);
            Deencapsulation.setField(expiredJob, "jobInfo", expiredInfo);

            // T5: both backupMeta and jobInfo must conservatively omit the token because history may have expired.
            expiredJob.omitStateTokenInBackupMeta();
            Assert.assertNull(PartitionStateToken.effective(
                    copiedExpired.getPartition(CatalogTestUtil.testPartitionId1)));
            expiredJob.omitStateTokenOfTaintedPartitions();
            Assert.assertNull(expiredInfo.getOlapTableInfo(olapTable.getName())
                    .getPartInfo(livePart.getName()).stateToken);

            // Control: a young backup (within history_job_keep_max_second) keeps its token across a normal version bump.
            givePartitionStateToken(masterEnv);
            OlapTable copiedFresh = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta freshMeta = new BackupMeta(Lists.newArrayList(copiedFresh), Lists.newArrayList());
            BackupJobInfo freshInfo = BackupJobInfo.fromCatalog(2L, "l_fresh", db.getFullName(), db.getId(),
                    BackupContent.ALL, freshMeta, snapshots, Maps.newHashMap());
            livePart.updateVisibleVersionAndTime(livePart.getVisibleVersion() + 1, System.currentTimeMillis());
            livePart.setStateToken(new PartitionStateToken("cccc", livePart.getVisibleVersion(),
                    livePart.getVisibleVersionTime()));

            BackupJob freshJob = new BackupJob();
            Deencapsulation.setField(freshJob, "env", masterEnv);
            Deencapsulation.setField(freshJob, "dbId", db.getId());
            Deencapsulation.setField(freshJob, "createTime", System.currentTimeMillis() - 5_000L);
            Deencapsulation.setField(freshJob, "backupMeta", freshMeta);
            Deencapsulation.setField(freshJob, "jobInfo", freshInfo);

            freshJob.omitStateTokenInBackupMeta();
            Assert.assertEquals("aaaa", PartitionStateToken.effective(
                    copiedFresh.getPartition(CatalogTestUtil.testPartitionId1)));
            freshJob.omitStateTokenOfTaintedPartitions();
            Assert.assertEquals("aaaa", freshInfo.getOlapTableInfo(olapTable.getName())
                    .getPartInfo(livePart.getName()).stateToken);

            // Dynamic config increase: an index job finishes after createTime and is purged while
            // history_job_keep_max_second is short (10s); then admin raises history_job_keep_max_second to 7 days.
            // SchemaChangeHandler's purged-job watermark must still cause the backup to omit its stale token.
            Config.history_job_keep_max_second = 10;
            givePartitionStateToken(masterEnv);
            OlapTable copiedDynamic = olapTable.selectiveCopy(null, MaterializedIndex.IndexExtState.VISIBLE, true);
            BackupMeta dynamicMeta = new BackupMeta(Lists.newArrayList(copiedDynamic), Lists.newArrayList());
            BackupJobInfo dynamicInfo = BackupJobInfo.fromCatalog(3L, "l_dyn", db.getFullName(), db.getId(),
                    BackupContent.ALL, dynamicMeta, snapshots, Maps.newHashMap());

            long now = System.currentTimeMillis();
            long dynamicCreateTime = now - 30_000L;
            IndexChangeJob purgedJob = createBuildIndexJob(schemaChangeHandler);
            purgedJob.setFinishedTimeMs(now - 20_000L);
            purgedJob.setJobState(IndexChangeJob.JobState.FINISHED);
            Deencapsulation.invoke(schemaChangeHandler, "clearExpireFinishedOrCancelledIndexChangeJobs");
            Assert.assertFalse(schemaChangeHandler.getIndexChangeJobs().containsKey(purgedJob.getJobId()));
            Assert.assertTrue(schemaChangeHandler.hasPurgedIndexChangeJobSince(dynamicCreateTime));

            // Advance live partition version and raise history_job_keep_max_second to 7 days.
            livePart.updateVisibleVersionAndTime(livePart.getVisibleVersion() + 1, System.currentTimeMillis());
            livePart.setStateToken(new PartitionStateToken("dddd", livePart.getVisibleVersion(),
                    livePart.getVisibleVersionTime()));
            Config.history_job_keep_max_second = 7 * 86400;

            BackupJob dynamicJob = new BackupJob();
            Deencapsulation.setField(dynamicJob, "env", masterEnv);
            Deencapsulation.setField(dynamicJob, "dbId", db.getId());
            Deencapsulation.setField(dynamicJob, "createTime", dynamicCreateTime);
            Deencapsulation.setField(dynamicJob, "backupMeta", dynamicMeta);
            Deencapsulation.setField(dynamicJob, "jobInfo", dynamicInfo);

            dynamicJob.omitStateTokenInBackupMeta();
            Assert.assertNull(PartitionStateToken.effective(
                    copiedDynamic.getPartition(CatalogTestUtil.testPartitionId1)));
            dynamicJob.omitStateTokenOfTaintedPartitions();
            Assert.assertNull(dynamicInfo.getOlapTableInfo(olapTable.getName())
                    .getPartInfo(livePart.getName()).stateToken);
        } finally {
            Config.restore_state_token_track = origTrack;
            Config.history_job_keep_max_second = origKeep;
        }
    }

    @Test
    // A job that is cancelled is asked as one that is finished: the cancel tainted the partition (a restore that
    // downloads it adopts the token of its backup and untaints it, and the job may have changed the files before that)
    public void testBackupAsksACancelledIndexJobAsAFinishedOne() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertTrue(indexChangeJob.cancel("user cancelled"));
        long cancelledTime = indexChangeJob.getFinishedTimeMs();
        Assert.assertNotEquals(-1L, cancelledTime);
        // the taint is not what is asked here: untaint the partition, as a download of a restore does
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertFalse(PartitionStateToken.isTainted(partition));

        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(cancelledTime - 1));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(cancelledTime));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(cancelledTime + 1));
    }

    @Test
    // The jobs are asked by table and partition: the job of another partition, or of another table, changes nothing
    // of this partition
    public void testBackupRecordsTheTokenOfAPartitionWhoseOnlyIndexJobsAreOfOtherPartitions() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is of another partition of the table (the token is given over the mark of the job again, so that it
        // is the jobs that are asked)
        indexChangeJob.setPartitionId(CatalogTestUtil.testPartitionId1 + 1);
        Partition partition = givePartitionStateToken(masterEnv);
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the job is of a partition with the id of this partition, of another table
        indexChangeJob.setPartitionId(CatalogTestUtil.testPartitionId1);
        schemaChangeHandler.getIndexChangeJobs().remove(indexChangeJob.getJobId());
        IndexChangeJob jobOfAnotherTable = new IndexChangeJob(masterEnv.getNextId(), CatalogTestUtil.testDbId1,
                CatalogTestUtil.testTableId1 + 1, "another_table", 1000L);
        jobOfAnotherTable.setPartitionId(CatalogTestUtil.testPartitionId1);
        schemaChangeHandler.getIndexChangeJobs().put(jobOfAnotherTable.getJobId(), jobOfAnotherTable);
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
    }

    @Test
    // A job that is done is removed after history_job_keep_max_second: one that ended since a backup (that is younger
    // than that) was created is still there to be asked
    public void testAJobThatEndedSinceAYoungBackupWasCreatedIsNotCleaned() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        givePartitionStateToken(masterEnv);
        IndexChangeJob indexChangeJob = createBuildIndexJob(schemaChangeHandler);
        long now = System.currentTimeMillis();
        indexChangeJob.setFinishedTimeMs(now - 1000L);
        indexChangeJob.setJobState(IndexChangeJob.JobState.FINISHED);
        // the job is no longer pending in the token, which was given again after it ended
        givePartitionStateToken(masterEnv);

        Deencapsulation.invoke(schemaChangeHandler, "clearExpireFinishedOrCancelledIndexChangeJobs");
        Assert.assertTrue(schemaChangeHandler.getIndexChangeJobs().containsKey(indexChangeJob.getJobId()));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(now - 2000L));
        Assert.assertEquals("aaaa", stateTokenRecordedByABackupCreatedAt(now));

        // only the jobs that ended long before any backup that could still be running was created are removed
        indexChangeJob.setFinishedTimeMs(now - (Config.history_job_keep_max_second + 10L) * 1000L);
        Deencapsulation.invoke(schemaChangeHandler, "clearExpireFinishedOrCancelledIndexChangeJobs");
        Assert.assertFalse(schemaChangeHandler.getIndexChangeJobs().containsKey(indexChangeJob.getJobId()));
    }

    // ---------------------------------------------------------------------------------------------
    // the id of a job that is not done, pending in the state token of its partition (PartitionStateToken)
    // ---------------------------------------------------------------------------------------------

    private static OlapTable theTestTableOfTheMaster() throws Exception {
        Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
        return (OlapTable) db.getTableOrDdlException(CatalogTestUtil.testTableId1);
    }

    // A backup of the test table names the partitions that have no token in effect before it takes the versions (the
    // tokens are tracked), and logs it. Whether it named the partition, on an edit log that is new for each call.
    private static boolean isNamedByABackup(Partition partition) throws Exception {
        EditLog editLog = Mockito.mock(EditLog.class);
        masterEnv.setEditLog(editLog);
        boolean origTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = true;
        try {
            Database db = masterEnv.getInternalCatalog().getDbOrDdlException(CatalogTestUtil.testDbId1);
            masterEnv.namePartitionsWithoutStateToken(db, theTestTableOfTheMaster());
        } finally {
            Config.restore_state_token_track = origTrack;
        }
        boolean named = PartitionStateToken.effective(partition) != null;
        Mockito.verify(editLog, named ? Mockito.times(1) : Mockito.never())
                .logSetPartitionStateToken(Mockito.any());
        return named;
    }

    // The tasks of the job all report that they are finished, as the backends do.
    private static void finishTheTasksOf(IndexChangeJob job) {
        Assert.assertTrue(job.invertedIndexBatchTask.getTaskNum() > 0);
        for (AgentTask agentTask : job.invertedIndexBatchTask.getAllTasks()) {
            agentTask.setFinished(true);
        }
    }

    // The job ends: it is cancelled, or its tasks are finished and the handler finishes it (of the jobs that are
    // running, only this one).
    private static void endTheJob(SchemaChangeHandler schemaChangeHandler, IndexChangeJob job, boolean cancel) {
        if (cancel) {
            Assert.assertTrue(job.cancel("user cancelled"));
            Assert.assertEquals(IndexChangeJob.JobState.CANCELLED, job.getJobState());
        } else {
            finishTheTasksOf(job);
            schemaChangeHandler.runAfterCatalogReady();
            Assert.assertEquals(IndexChangeJob.JobState.FINISHED, job.getJobState());
        }
    }

    // While the job (BUILD INDEX or DROP INDEX) is not done, the partition is not named by a backup, which records no
    // token of it, and a restore does not keep it, by its token or by its digest, whether or not the frontend knows
    // the job. When the job finishes its id is not pending any more and the partition is not tainted (a DROP INDEX
    // makes a job of every partition of the table, so a taint would cost the table its tokens for good): a backup
    // names it again, and records the name for the backups that are created after the job ended.
    private void assertTheJobInProgressKeepsTheNamesAndTheReuseAwayFromThePartition(boolean isDrop) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        OlapTable olapTable = theTestTableOfTheMaster();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        Map<Long, Set<Long>> noJobIsKnown = Collections.emptyMap();
        Assert.assertNull(partition.getStateToken());

        IndexChangeJob job = createIndexChangeJob(schemaChangeHandler, isDrop);
        for (boolean tasksAreRunning : new boolean[] {false, true}) {
            if (tasksAreRunning) {
                schemaChangeHandler.runAfterCatalogReady();
                Assert.assertEquals(IndexChangeJob.JobState.RUNNING, job.getJobState());
            }
            Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(partition));
            Assert.assertFalse(PartitionStateToken.isTainted(partition));
            Assert.assertNull(PartitionStateToken.effective(partition));
            // a backup does not name the partition, nor records a token of it
            Assert.assertFalse(isNamedByABackup(partition));
            Assert.assertNull(PartitionStateToken.effective(partition));
            Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(partition));
            Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
            // a restore does not keep the partition: the mark is enough, and so are the jobs
            Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(),
                    partition));
            Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(
                    schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs(), olapTable.getId(), partition));
        }

        endTheJob(schemaChangeHandler, job, false);
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(), partition));
        Assert.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(
                schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs(), olapTable.getId(), partition));
        // the partition is named, by a backup that is created after the job ended and not before
        Assert.assertTrue(isNamedByABackup(partition));
        String named = PartitionStateToken.effective(partition);
        Assert.assertNotNull(named);
        Assert.assertEquals(named, stateTokenRecordedByABackupCreatedAt(job.getFinishedTimeMs() + 1));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(job.getFinishedTimeMs()));
    }

    @Test
    public void testBuildIndexJobInProgressKeepsTheNamesAndTheReuseAwayFromThePartition() throws Exception {
        assertTheJobInProgressKeepsTheNamesAndTheReuseAwayFromThePartition(false);
    }

    @Test
    public void testDropIndexJobInProgressKeepsTheNamesAndTheReuseAwayFromThePartition() throws Exception {
        assertTheJobInProgressKeepsTheNamesAndTheReuseAwayFromThePartition(true);
    }

    // Two jobs of the partition (the BUILD INDEX of two indexes): the mark has both ids, a job that ends removes its
    // own only, and the partition stays marked until the last one ends, whichever way each of them ends. A job that
    // is cancelled taints the partition, which no job that ends after it undoes.
    private void assertTwoJobsOfThePartition(boolean firstIsCancelled, boolean secondIsCancelled) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        OlapTable olapTable = theTestTableOfTheMaster();
        Partition partition = olapTable.getPartition(CatalogTestUtil.testPartitionId1);
        Map<Long, Set<Long>> noJobIsKnown = Collections.emptyMap();

        IndexChangeJob first = createIndexChangeJob(schemaChangeHandler, "index1", 1, false);
        IndexChangeJob second = createIndexChangeJob(schemaChangeHandler, "index2", 0, false);
        Assert.assertNotEquals(first.getJobId(), second.getJobId());
        Assert.assertEquals(Sets.newHashSet(first.getJobId(), second.getJobId()), pendingJobIds(partition));
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, first.getJobState());
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, second.getJobState());

        // the first job ends: the second is not done, and the partition is not a one that may be named or kept
        endTheJob(schemaChangeHandler, first, firstIsCancelled);
        Assert.assertEquals(Sets.newHashSet(second.getJobId()), pendingJobIds(partition));
        Assert.assertEquals(firstIsCancelled, PartitionStateToken.isTainted(partition));
        Assert.assertEquals(!firstIsCancelled, partition.getStateToken().isBad());
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(), partition));
        Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(
                schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs(), olapTable.getId(), partition));
        Assert.assertFalse(isNamedByABackup(partition));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));

        // the second job ends, the last one: nothing is pending
        endTheJob(schemaChangeHandler, second, secondIsCancelled);
        boolean tainted = firstIsCancelled || secondIsCancelled;
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertEquals(tainted, PartitionStateToken.isTainted(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));
        Assert.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(), partition));
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        // a partition that no job tainted is named by a backup again
        Assert.assertEquals(!tainted, isNamedByABackup(partition));
        Assert.assertEquals(!tainted, PartitionStateToken.effective(partition) != null);
    }

    @Test
    public void testTheMarkOfTwoJobsEndsWithTheLastOneThatFinishes() throws Exception {
        assertTwoJobsOfThePartition(false, false);
    }

    @Test
    public void testTheMarkOfTwoJobsEndsWithTheSecondOneThatIsCancelled() throws Exception {
        assertTwoJobsOfThePartition(false, true);
    }

    @Test
    public void testTheMarkOfTwoJobsEndsWithTheSecondOneAfterTheFirstOneWasCancelled() throws Exception {
        assertTwoJobsOfThePartition(true, false);
    }

    @Test
    public void testTheMarkOfTwoJobsEndsWithTheSecondOneAfterBothWereCancelled() throws Exception {
        assertTwoJobsOfThePartition(true, true);
    }

    // The frontend writes its image while the job is not done, and starts from it: the partition is in the image with
    // the id of the job pending in its token, the jobs are not. The job is not known any more, nothing ends it, and
    // the mark stays: a backup does not name the partition, nor records a token of it, and a restore does not keep it,
    // until the log of the end of the job (when it ended after the image) is replayed, or a restore downloads the
    // partition as a whole (RestoreJobTaintClearTest).
    private void assertTheMarkOfAJobThatTheFrontendLostByARestart(boolean cancelled) throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
        OlapTable olapTable = theTestTableOfTheMaster();
        Partition partition = givePartitionStateToken(masterEnv);
        Map<Long, Set<Long>> noJobIsKnown = Collections.emptyMap();

        IndexChangeJob job = createBuildIndexJob(schemaChangeHandler);
        schemaChangeHandler.runAfterCatalogReady();
        Assert.assertEquals(IndexChangeJob.JobState.RUNNING, job.getJobState());
        // the image: the partition and its token, with the mark of the job
        String image = GsonUtils.GSON.toJson(partition);
        Assert.assertTrue(image, image.contains("\"pij\":[" + job.getJobId() + "]"));
        // the job ends after the image, and the log of its end is what is replayed after the image
        endTheJob(schemaChangeHandler, job, cancelled);
        String logOfTheEnd = job.toJson();

        // the frontend starts from the image: the partition as it was, and no job (nor task) of the handler
        partition.setStateToken(GsonUtils.GSON.fromJson(image, Partition.class).getStateToken());
        schemaChangeHandler.getIndexChangeJobs().clear();
        schemaChangeHandler.runnableIndexChangeJob.clear();
        AgentTaskQueue.clearAllTasks();
        Assert.assertTrue(schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs().isEmpty());
        Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(partition));
        Assert.assertFalse(PartitionStateToken.isTainted(partition));
        Assert.assertNull(PartitionStateToken.effective(partition));
        // not named, no token recorded, not kept: the mark is all that is left of the job
        Assert.assertFalse(isNamedByABackup(partition));
        Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(partition));
        Assert.assertNull(stateTokenRecordedByABackupCreatedAt(System.currentTimeMillis()));
        Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(), partition));
        Assert.assertTrue(RestoreReuseJudge.hasUnfinishedIndexChangeJob(
                schemaChangeHandler.getPartitionIdsOfUnfinishedIndexChangeJobs(), olapTable.getId(), partition));

        // the log of the end of the job is replayed: the job ends as it did on the frontend that wrote the log
        schemaChangeHandler.replayIndexChangeJob(GsonUtils.GSON.fromJson(logOfTheEnd, IndexChangeJob.class));
        Assert.assertTrue(pendingJobIds(partition).isEmpty());
        Assert.assertEquals(cancelled, PartitionStateToken.isTainted(partition));
        Assert.assertEquals(!cancelled, partition.getStateToken().isBad());
        Assert.assertFalse(RestoreReuseJudge.hasUnfinishedIndexChangeJob(noJobIsKnown, olapTable.getId(), partition));
        Assert.assertEquals(!cancelled, isNamedByABackup(partition));
    }

    @Test
    public void testTheMarkOfAFinishedJobThatTheFrontendLostByARestartIsRemovedByTheReplayOfItsEnd()
            throws Exception {
        assertTheMarkOfAJobThatTheFrontendLostByARestart(false);
    }

    @Test
    public void testTheMarkOfACancelledJobThatTheFrontendLostByARestartIsRemovedByTheReplayOfItsEnd()
            throws Exception {
        assertTheMarkOfAJobThatTheFrontendLostByARestart(true);
    }

    // The tracking of the tokens is off: the switch is for the names that are given, as a taint and an invalidation
    // are not. The mark is made when the job is created, and removed when it ends, so that a restore that does not
    // track the tokens does not keep the partition of a job that is not done, and the tokens that were given before
    // the switch was turned off are not named by a job that is not done.
    @Test
    public void testTheMarkOfTheJobDoesNotDependOnTheTrackingOfTheTokens() throws Exception {
        fakeEnv = new FakeEnv();
        fakeEditLog = new FakeEditLog();
        FakeEnv.setEnv(masterEnv);
        boolean origTrack = Config.restore_state_token_track;
        Config.restore_state_token_track = false;
        try {
            SchemaChangeHandler schemaChangeHandler = Env.getCurrentEnv().getSchemaChangeHandler();
            Partition partition = givePartitionStateToken(masterEnv);
            IndexChangeJob job = createBuildIndexJob(schemaChangeHandler);
            Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(partition));
            Assert.assertNull(PartitionStateToken.effective(partition));
            Partition slavePartition = givePartitionStateToken(slaveEnv);
            replayOnSlave(job.toJson());
            Assert.assertEquals(Sets.newHashSet(job.getJobId()), pendingJobIds(slavePartition));
            Assert.assertNull(PartitionStateToken.effective(slavePartition));

            schemaChangeHandler.runAfterCatalogReady();
            endTheJob(schemaChangeHandler, job, false);
            Assert.assertTrue(pendingJobIds(partition).isEmpty());
            Assert.assertTrue(partition.getStateToken().isBad());
            replayOnSlave(job.toJson());
            Assert.assertTrue(pendingJobIds(slavePartition).isEmpty());
            Assert.assertTrue(slavePartition.getStateToken().isBad());
        } finally {
            Config.restore_state_token_track = origTrack;
        }
    }
}
